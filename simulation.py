

import json
import time
import random
import logging
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import argparse

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SmartCitySensor:
    """Base class for all sensor types"""
    
    def __init__(self, device_id, zone, device_type, message_size=200, rate=1.0, loss_rate=0.0):
        self.device_id = device_id
        self.zone = zone
        self.device_type = device_type
        self.message_size = message_size
        self.rate = rate  # messages per second
        self.loss_rate = loss_rate
        self.seqno = 0
        
    def should_drop(self):
        """Simulate packet loss"""
        return random.random() < self.loss_rate
    
    def generate_message(self):
        """Generate sensor reading - override in subclasses"""
        raise NotImplementedError
        
    def get_message(self):
        """Get timestamped message with metadata"""
        self.seqno += 1
        
        if self.should_drop():
            return None
            
        data = self.generate_message()
        
        message = {
            'device_id': self.device_id,
            'city_zone': self.zone,
            'device_type': self.device_type,
            'timestamp_device': datetime.utcnow().isoformat(),
            'seqno': self.seqno,
            'data': data
        }
        
        return message


class TrafficSensor(SmartCitySensor):
    """Traffic monitoring sensor"""
    
    def __init__(self, device_id, zone, **kwargs):
        super().__init__(device_id, zone, 'traffic', message_size=300, rate=2.0, **kwargs)
        self.vehicle_count = random.randint(20, 100)
        self.avg_speed = random.uniform(30, 60)
        
    def generate_message(self):
        # Simulate traffic patterns with some randomness
        self.vehicle_count += random.randint(-5, 5)
        self.vehicle_count = max(0, min(200, self.vehicle_count))
        
        self.avg_speed += random.uniform(-5, 5)
        self.avg_speed = max(0, min(120, self.avg_speed))
        
        occupancy = min(100, (self.vehicle_count / 150) * 100)
        
        # Random incident detection
        incident = random.random() < 0.01
        
        return {
            'vehicle_count': self.vehicle_count,
            'avg_speed': round(self.avg_speed, 2),
            'occupancy': round(occupancy, 2),
            'incident': incident
        }


class AirQualitySensor(SmartCitySensor):
    """Air quality monitoring sensor"""
    
    def __init__(self, device_id, zone, **kwargs):
        super().__init__(device_id, zone, 'air_quality', message_size=400, rate=0.5, **kwargs)
        self.pm25 = random.uniform(10, 50)
        self.pm10 = random.uniform(20, 80)
        self.no2 = random.uniform(20, 100)
        self.co = random.uniform(0.5, 2.5)
        
    def generate_message(self):
        # Simulate air quality variations
        self.pm25 += random.uniform(-5, 5)
        self.pm25 = max(0, min(300, self.pm25))
        
        self.pm10 += random.uniform(-8, 8)
        self.pm10 = max(0, min(500, self.pm10))
        
        self.no2 += random.uniform(-10, 10)
        self.no2 = max(0, min(400, self.no2))
        
        self.co += random.uniform(-0.2, 0.2)
        self.co = max(0, min(50, self.co))
        
        # Calculate simple AQI (US EPA approximation)
        aqi = max(
            self.pm25 * 2,
            self.pm10 * 1.5,
            self.no2 * 0.5
        )
        
        return {
            'pm25': round(self.pm25, 2),
            'pm10': round(self.pm10, 2),
            'no2': round(self.no2, 2),
            'co': round(self.co, 3),
            'aqi': round(aqi, 2),
            'sensor_health': random.choice(['good', 'good', 'good', 'calibration_needed'])
        }


class WeatherSensor(SmartCitySensor):
    """Weather monitoring sensor"""
    
    def __init__(self, device_id, zone, **kwargs):
        super().__init__(device_id, zone, 'weather', message_size=350, rate=0.2, **kwargs)
        self.temperature = random.uniform(15, 30)
        self.humidity = random.uniform(40, 80)
        self.pressure = random.uniform(990, 1020)
        self.rainfall = 0
        self.wind_speed = random.uniform(0, 20)
        
    def generate_message(self):
        # Simulate weather variations
        self.temperature += random.uniform(-1, 1)
        self.temperature = max(-20, min(50, self.temperature))
        
        self.humidity += random.uniform(-5, 5)
        self.humidity = max(0, min(100, self.humidity))
        
        self.pressure += random.uniform(-2, 2)
        self.pressure = max(950, min(1050, self.pressure))
        
        # Rainfall burst detection
        if random.random() < 0.05:
            self.rainfall = random.uniform(0, 10)
        else:
            self.rainfall = max(0, self.rainfall - 0.5)
            
        self.wind_speed += random.uniform(-2, 2)
        self.wind_speed = max(0, min(50, self.wind_speed))
        
        return {
            'temperature': round(self.temperature, 2),
            'humidity': round(self.humidity, 2),
            'pressure': round(self.pressure, 2),
            'rainfall': round(self.rainfall, 2),
            'wind_speed': round(self.wind_speed, 2)
        }


class SmartCitySimulator:
    """Main simulator managing all sensors"""
    
    def __init__(self, kafka_bootstrap='localhost:29092', num_devices=100, zones=5, loss_rate=0.01):
        self.kafka_bootstrap = kafka_bootstrap
        self.num_devices = num_devices
        self.zones = zones
        self.loss_rate = loss_rate
        self.sensors = []
        self.producer = None
        
        logger.info(f"Initializing Smart City Simulator: {num_devices} devices across {zones} zones")
        
    def connect_kafka(self):
        """Connect to Kafka broker"""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.kafka_bootstrap,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3,
                max_in_flight_requests_per_connection=5
            )
            logger.info(f"Connected to Kafka at {self.kafka_bootstrap}")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            return False
            
    def create_sensors(self):
        """Create sensor instances"""
        zone_names = [f"zone_{i+1}" for i in range(self.zones)]
        
        # Distribute sensors across types and zones
        traffic_count = int(self.num_devices * 0.4)
        air_count = int(self.num_devices * 0.3)
        weather_count = self.num_devices - traffic_count - air_count
        
        device_id = 0
        
        # Traffic sensors
        for i in range(traffic_count):
            zone = zone_names[i % self.zones]
            sensor = TrafficSensor(f"traffic_{device_id}", zone, loss_rate=self.loss_rate)
            self.sensors.append(sensor)
            device_id += 1
            
        # Air quality sensors
        for i in range(air_count):
            zone = zone_names[i % self.zones]
            sensor = AirQualitySensor(f"air_{device_id}", zone, loss_rate=self.loss_rate)
            self.sensors.append(sensor)
            device_id += 1
            
        # Weather sensors
        for i in range(weather_count):
            zone = zone_names[i % self.zones]
            sensor = WeatherSensor(f"weather_{device_id}", zone, loss_rate=self.loss_rate)
            self.sensors.append(sensor)
            device_id += 1
            
        logger.info(f"Created {len(self.sensors)} sensors: {traffic_count} traffic, {air_count} air, {weather_count} weather")
        
    def get_topic(self, sensor):
        """Get Kafka topic for sensor"""
        return f"{sensor.device_type}.{sensor.zone}"
        
    def send_message(self, sensor, message):
        """Send message to Kafka"""
        topic = self.get_topic(sensor)
        try:
            future = self.producer.send(topic, value=message)
            future.get(timeout=5)
            return True
        except KafkaError as e:
            logger.error(f"Failed to send message from {sensor.device_id}: {e}")
            return False
            
    def run(self, duration=None):
        """Run simulation"""
        if not self.connect_kafka():
            logger.error("Cannot start simulation without Kafka connection")
            return
            
        self.create_sensors()
        
        logger.info(f"Starting simulation (duration: {duration}s)" if duration else "Starting continuous simulation")
        
        start_time = time.time()
        message_count = 0
        dropped_count = 0
        
        try:
            while True:
                cycle_start = time.time()
                
                for sensor in self.sensors:
                    # Check if it's time to send based on rate
                    if random.random() < sensor.rate:
                        message = sensor.get_message()
                        
                        if message is None:
                            dropped_count += 1
                            continue
                            
                        if self.send_message(sensor, message):
                            message_count += 1
                            
                            if message_count % 100 == 0:
                                elapsed = time.time() - start_time
                                rate = message_count / elapsed if elapsed > 0 else 0
                                logger.info(f"Sent {message_count} messages ({rate:.2f} msg/s), dropped {dropped_count}")
                
                # Check duration
                if duration and (time.time() - start_time) >= duration:
                    logger.info(f"Simulation completed: {duration}s")
                    break
                    
                # Sleep to maintain approximate 1Hz cycle
                cycle_time = time.time() - cycle_start
                if cycle_time < 1.0:
                    time.sleep(1.0 - cycle_time)
                    
        except KeyboardInterrupt:
            logger.info("Simulation interrupted by user")
        finally:
            self.shutdown()
            
        elapsed = time.time() - start_time
        logger.info(f"Simulation stats: {message_count} sent, {dropped_count} dropped in {elapsed:.2f}s")
        
    def shutdown(self):
        """Clean shutdown"""
        if self.producer:
            logger.info("Flushing and closing Kafka producer...")
            self.producer.flush()
            self.producer.close()


def main():
    parser = argparse.ArgumentParser(description='Smart City IoT Simulator')
    parser.add_argument('--kafka', default='localhost:29092', help='Kafka bootstrap server')
    parser.add_argument('--devices', type=int, default=100, help='Number of devices')
    parser.add_argument('--zones', type=int, default=5, help='Number of city zones')
    parser.add_argument('--loss', type=float, default=0.01, help='Packet loss rate (0.0-1.0)')
    parser.add_argument('--duration', type=int, help='Simulation duration in seconds (infinite if not set)')
    
    args = parser.parse_args()
    
    simulator = SmartCitySimulator(
        kafka_bootstrap=args.kafka,
        num_devices=args.devices,
        zones=args.zones,
        loss_rate=args.loss
    )
    
    simulator.run(duration=args.duration)


if __name__ == '__main__':
    main()
