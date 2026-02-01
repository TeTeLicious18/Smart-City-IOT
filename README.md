# 🏙️ Smart City IoT Data Platform

A cloud-based, end-to-end smart city data platform that ingests simulated sensor streams (traffic, air quality, weather), processes them in near-real time, and visualizes results through Grafana dashboards.

![Python](https://img.shields.io/badge/Python-3.8+-blue.svg)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED.svg)
![Kafka](https://img.shields.io/badge/Apache-Kafka-231F20.svg)
![Spark](https://img.shields.io/badge/Apache-Spark-E25A1C.svg)
![InfluxDB](https://img.shields.io/badge/InfluxDB-2.7-22ADF6.svg)
![Grafana](https://img.shields.io/badge/Grafana-10.2-F46800.svg)

## 📋 Table of Contents

- [Architecture](#-architecture)
- [Features](#-features)
- [Prerequisites](#-prerequisites)
- [Quick Start](#-quick-start)
- [Configuration](#-configuration)
- [Sensor Types](#-sensor-types)
- [KPIs & Metrics](#-kpis--metrics)
- [Project Structure](#-project-structure)
- [Scalability](#-scalability)
- [License](#-license)

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          SMART CITY IoT PLATFORM                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌──────────────┐     ┌──────────────┐     ┌──────────────────────────────┐ │
│  │   Simulated  │     │    MQTT      │     │         Apache Kafka         │ │
│  │   Sensors    │────▶│  Mosquitto   │────▶│  (Topics per domain+zone)    │ │
│  │  (Python)    │     │   (Optional) │     │  traffic.zone_1, air.zone_2  │ │
│  └──────────────┘     └──────────────┘     └──────────────────────────────┘ │
│        │                                              │                      │
│        │              ┌───────────────────────────────┘                      │
│        │              ▼                                                      │
│        │     ┌──────────────────────────────┐                               │
│        │     │   Spark Structured Streaming │                               │
│        │     │   - ETL & Aggregation        │                               │
│        │     │   - Latency Tracking         │                               │
│        │     │   - Anomaly Detection        │                               │
│        │     └──────────────────────────────┘                               │
│        │                    │                                                │
│        │                    ▼                                                │
│        │     ┌──────────────────────────────┐     ┌───────────────────────┐ │
│        │     │         InfluxDB             │────▶│       Grafana         │ │
│        │     │    (Time-Series Storage)     │     │   (Dashboards)        │ │
│        │     └──────────────────────────────┘     └───────────────────────┘ │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

## ✨ Features

### Multi-Domain Sensor Simulation
- **Traffic Monitoring**: Vehicle count, average speed, occupancy, incident detection
- **Air Quality**: PM2.5, PM10, NO₂, CO levels with AQI computation
- **Weather**: Temperature, humidity, pressure, rainfall, wind speed

### Multi-Tenant Architecture
- Support for 3-5 city zones with isolated data streams
- Zone-based Kafka topics (`traffic.zone_1`, `air_quality.zone_2`, etc.)
- Per-zone aggregations and dashboards

### Real-Time Processing
- **Spark Structured Streaming** with exactly-once semantics
- Rolling window aggregations (1-min, 5-min)
- Late data handling with 2-minute watermarks
- Latency tracking (p50, p95, p99)

### Scalability Testing
- Configurable device count: 100 to 1000+ devices
- Adjustable message rates: 0.2-5 Hz per sensor
- Packet loss simulation: 0-3%
- Message sizes: 100-600 bytes

## 📦 Prerequisites

- **Docker** & **Docker Compose** v2.0+
- **Python** 3.8+
- **8GB RAM** minimum (16GB recommended)
- **Ports available**: 2181, 3000, 7077, 8080, 8081, 8086, 9092, 29092

## 🚀 Quick Start

### 1. Clone the Repository
```bash
git clone https://github.com/yourusername/smart-city-iot.git
cd smart-city-iot
```

### 2. Start All Services
```bash
# Option A: Automated startup
chmod +x start_simulation.sh
./start_simulation.sh

# Option B: Manual startup
docker-compose up -d
sleep 120  # Wait for Kafka to be ready
```

### 3. Setup Python Environment
```bash
python -m venv venv
source venv/bin/activate  # Linux/Mac
# OR
.\venv\Scripts\activate   # Windows

pip install -r requirements.txt
```

### 4. Run the Simulation
```bash
python simulation.py --devices 100 --zones 5
```

### 5. Start Spark Streaming
```bash
# Install dependencies in Spark container
docker exec -it spark-master pip install influxdb-client

# Submit Spark job
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/spark/apps/spark_streaming.py
```

### 6. Access Dashboards
| Service   | URL                       | Credentials     |
|-----------|---------------------------|-----------------|
| Grafana   | http://localhost:3000     | admin / admin   |
| Spark UI  | http://localhost:8080     | -               |
| InfluxDB  | http://localhost:8086     | admin / adminpassword |

## ⚙️ Configuration

### Simulation Parameters
```bash
python simulation.py \
  --kafka localhost:29092 \
  --devices 100 \
  --zones 5 \
  --loss 0.01 \
  --duration 3600  # Optional: run for 1 hour
```

| Parameter    | Default         | Description                    |
|--------------|-----------------|--------------------------------|
| `--kafka`    | localhost:29092 | Kafka bootstrap server         |
| `--devices`  | 100             | Total number of IoT devices    |
| `--zones`    | 5               | Number of city zones           |
| `--loss`     | 0.01            | Packet loss rate (0.0-1.0)     |
| `--duration` | None            | Simulation duration in seconds |

### Docker Services
All services are configured in `docker-compose.yml`:

| Service       | Port(s)       | Description                 |
|---------------|---------------|-----------------------------|
| Zookeeper     | 2181          | Kafka coordination          |
| Kafka         | 9092, 29092   | Message streaming           |
| Spark Master  | 7077, 8080    | Stream processing           |
| Spark Worker  | 8081          | Processing executor         |
| InfluxDB      | 8086          | Time-series database        |
| Grafana       | 3000          | Visualization               |
| Mosquitto     | 1883, 9001    | MQTT broker (optional)      |

## 📊 Sensor Types

### Traffic Sensors (40% of devices)
```json
{
  "device_id": "traffic_0",
  "city_zone": "zone_1",
  "device_type": "traffic",
  "timestamp_device": "2024-01-15T10:30:00.000Z",
  "seqno": 1234,
  "data": {
    "vehicle_count": 85,
    "avg_speed": 45.2,
    "occupancy": 56.7,
    "incident": false
  }
}
```

### Air Quality Sensors (30% of devices)
```json
{
  "device_id": "air_45",
  "city_zone": "zone_2",
  "device_type": "air_quality",
  "data": {
    "pm25": 35.2,
    "pm10": 48.6,
    "no2": 52.3,
    "co": 1.2,
    "aqi": 70.4,
    "sensor_health": "good"
  }
}
```

### Weather Sensors (30% of devices)
```json
{
  "device_id": "weather_80",
  "city_zone": "zone_3",
  "device_type": "weather",
  "data": {
    "temperature": 22.5,
    "humidity": 65.0,
    "pressure": 1013.2,
    "rainfall": 0.0,
    "wind_speed": 12.3
  }
}
```

## 📈 KPIs & Metrics

### Latency Measurements
| Metric              | Description                          | Target     |
|---------------------|--------------------------------------|------------|
| Sensor → Kafka      | Device to broker latency             | < 100 ms   |
| Kafka → Spark       | Ingestion latency                    | < 500 ms   |
| Spark Processing    | Window aggregation time              | < 1000 ms  |
| End-to-End          | Sensor → Grafana visibility          | < 2000 ms  |

### Throughput Targets
- **Sustained**: 500+ messages/second
- **Peak**: 2000+ messages/second
- **Consumer Lag**: < 1000 records

### Data Quality
- Late data rate: < 1%
- Duplicate rate: < 0.1%
- Exactly-once semantics with checkpointing

## 📁 Project Structure

```
smart-city-iot/
├── docker-compose.yml      # Service orchestration
├── simulation.py           # IoT device simulator
├── spark_streaming.py      # Spark processing pipeline
├── requirements.txt        # Python dependencies
├── start_simulation.sh     # Automated startup script
├── stop_simulation.sh      # Graceful shutdown script
├── mosquitto/
│   └── config/
│       └── mosquitto.conf  # MQTT broker config
└── spark-apps/
    └── spark_streaming.py  # Mounted to Spark container
```

## 📐 Scalability

### Tested Configurations

| Devices | Zones | Kafka Partitions | Spark Executors | Max Throughput |
|---------|-------|------------------|-----------------|----------------|
| 100     | 5     | 6                | 1               | ~500 msg/s     |
| 300     | 5     | 12               | 2               | ~1200 msg/s    |
| 600     | 5     | 18               | 3               | ~2000 msg/s    |
| 1000+   | 5     | 24               | 4               | ~3500 msg/s    |

### Scaling Guidelines
1. Increase Kafka partitions proportionally to device count
2. Add Spark workers for higher throughput
3. Consider InfluxDB clustering for storage at scale

## 🛑 Stopping Services

```bash
# Option A: Automated shutdown
./stop_simulation.sh

# Option B: Manual shutdown
# 1. Stop simulation (Ctrl+C in terminal)
# 2. Stop containers
docker-compose down
```

Data is preserved in Docker volumes and will persist across restarts.

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

**Built with ❤️ for Smart City Research**
