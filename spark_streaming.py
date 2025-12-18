"""
Spark Structured Streaming Pipeline for Smart City Data
WITH LATENCY TRACKING
Processes Kafka streams and writes to InfluxDB
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# InfluxDB Configuration
INFLUXDB_URL = "http://influxdb:8086"
INFLUXDB_TOKEN = "my-super-secret-auth-token"
INFLUXDB_ORG = "smartcity"
INFLUXDB_BUCKET = "sensors"


def create_spark_session():
    """Create Spark session with Kafka support"""
    return SparkSession.builder \
        .appName("SmartCityStreaming") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
        .getOrCreate()


def get_kafka_stream(spark, topics):
    """Read from Kafka topics"""
    return spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", topics) \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 1000) \
        .load()


def process_traffic_stream(df):
    """Process traffic sensor data"""
    schema = StructType([
        StructField("device_id", StringType()),
        StructField("city_zone", StringType()),
        StructField("device_type", StringType()),
        StructField("timestamp_device", StringType()),
        StructField("seqno", LongType()),
        StructField("data", StructType([
            StructField("vehicle_count", IntegerType()),
            StructField("avg_speed", DoubleType()),
            StructField("occupancy", DoubleType()),
            StructField("incident", BooleanType())
        ]))
    ])
    
    parsed = df.select(
        from_json(col("value").cast("string"), schema).alias("json"),
        col("timestamp").alias("kafka_timestamp")
    ).select("json.*", "kafka_timestamp")
    
    # Add processing timestamp
    parsed = parsed.withColumn("timestamp_processed", current_timestamp())
    
    # Calculate latency (milliseconds from device to Kafka)
    parsed = parsed.withColumn(
        "latency_ms",
        (unix_timestamp("timestamp_processed") - unix_timestamp(to_timestamp("timestamp_device"))) * 1000
    )
    
    # Rolling aggregations (1-minute window)
    windowed = parsed \
        .withWatermark("timestamp_processed", "2 minutes") \
        .groupBy(
            window("timestamp_processed", "1 minute"),
            "city_zone"
        ).agg(
            avg("data.vehicle_count").alias("avg_vehicle_count"),
            avg("data.avg_speed").alias("avg_speed"),
            avg("data.occupancy").alias("avg_occupancy"),
            sum(when(col("data.incident") == True, 1).otherwise(0)).alias("incident_count"),
            count("*").alias("message_count"),
            avg("latency_ms").alias("avg_latency_ms"),
            expr("percentile_approx(latency_ms, 0.95)").alias("p95_latency_ms"),
            expr("percentile_approx(latency_ms, 0.99)").alias("p99_latency_ms")
        )
    
    return windowed


def process_air_stream(df):
    """Process air quality sensor data"""
    schema = StructType([
        StructField("device_id", StringType()),
        StructField("city_zone", StringType()),
        StructField("device_type", StringType()),
        StructField("timestamp_device", StringType()),
        StructField("seqno", LongType()),
        StructField("data", StructType([
            StructField("pm25", DoubleType()),
            StructField("pm10", DoubleType()),
            StructField("no2", DoubleType()),
            StructField("co", DoubleType()),
            StructField("aqi", DoubleType()),
            StructField("sensor_health", StringType())
        ]))
    ])
    
    parsed = df.select(
        from_json(col("value").cast("string"), schema).alias("json"),
        col("timestamp").alias("kafka_timestamp")
    ).select("json.*", "kafka_timestamp")
    
    parsed = parsed.withColumn("timestamp_processed", current_timestamp())
    
    # Calculate latency
    parsed = parsed.withColumn(
        "latency_ms",
        (unix_timestamp("timestamp_processed") - unix_timestamp(to_timestamp("timestamp_device"))) * 1000
    )
    
    # Rolling aggregations (5-minute window for air quality)
    windowed = parsed \
        .withWatermark("timestamp_processed", "2 minutes") \
        .groupBy(
            window("timestamp_processed", "5 minutes"),
            "city_zone"
        ).agg(
            avg("data.pm25").alias("avg_pm25"),
            avg("data.pm10").alias("avg_pm10"),
            avg("data.no2").alias("avg_no2"),
            avg("data.co").alias("avg_co"),
            avg("data.aqi").alias("avg_aqi"),
            max("data.aqi").alias("max_aqi"),
            count("*").alias("message_count"),
            avg("latency_ms").alias("avg_latency_ms"),
            expr("percentile_approx(latency_ms, 0.95)").alias("p95_latency_ms")
        )
    
    return windowed


def process_weather_stream(df):
    """Process weather sensor data"""
    schema = StructType([
        StructField("device_id", StringType()),
        StructField("city_zone", StringType()),
        StructField("device_type", StringType()),
        StructField("timestamp_device", StringType()),
        StructField("seqno", LongType()),
        StructField("data", StructType([
            StructField("temperature", DoubleType()),
            StructField("humidity", DoubleType()),
            StructField("pressure", DoubleType()),
            StructField("rainfall", DoubleType()),
            StructField("wind_speed", DoubleType())
        ]))
    ])
    
    parsed = df.select(
        from_json(col("value").cast("string"), schema).alias("json"),
        col("timestamp").alias("kafka_timestamp")
    ).select("json.*", "kafka_timestamp")
    
    parsed = parsed.withColumn("timestamp_processed", current_timestamp())
    
    # Calculate latency
    parsed = parsed.withColumn(
        "latency_ms",
        (unix_timestamp("timestamp_processed") - unix_timestamp(to_timestamp("timestamp_device"))) * 1000
    )
    
    # Detect rainfall bursts
    parsed = parsed.withColumn(
        "rainfall_burst",
        when(col("data.rainfall") > 5.0, True).otherwise(False)
    )
    
    # Rolling aggregations (5-minute window)
    windowed = parsed \
        .withWatermark("timestamp_processed", "2 minutes") \
        .groupBy(
            window("timestamp_processed", "5 minutes"),
            "city_zone"
        ).agg(
            avg("data.temperature").alias("avg_temperature"),
            avg("data.humidity").alias("avg_humidity"),
            avg("data.pressure").alias("avg_pressure"),
            sum("data.rainfall").alias("total_rainfall"),
            avg("data.wind_speed").alias("avg_wind_speed"),
            sum(when(col("rainfall_burst") == True, 1).otherwise(0)).alias("rainfall_burst_count"),
            count("*").alias("message_count"),
            avg("latency_ms").alias("avg_latency_ms"),
            expr("percentile_approx(latency_ms, 0.95)").alias("p95_latency_ms")
        )
    
    return windowed


def write_to_influxdb(batch_df, batch_id, measurement_name):
    """Write batch to InfluxDB"""
    try:
        client = InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)
        write_api = client.write_api(write_options=SYNCHRONOUS)
        
        rows = batch_df.collect()
        points = []
        
        for row in rows:
            point = Point(measurement_name)
            
            # Add tags
            if 'city_zone' in row:
                point.tag("zone", row['city_zone'])
            
            # Add timestamp
            if 'window' in row:
                point.time(row['window']['start'])
            
            # Add fields (all numeric columns)
            for field in row.asDict():
                if field not in ['window', 'city_zone']:
                    value = row[field]
                    if isinstance(value, (int, float)):
                        point.field(field, float(value))
            
            points.append(point)
        
        if points:
            write_api.write(bucket=INFLUXDB_BUCKET, record=points)
            logger.info(f"Wrote {len(points)} points to {measurement_name} (batch {batch_id})")
        
        client.close()
        
    except Exception as e:
        logger.error(f"Error writing to InfluxDB: {e}")


def main():
    """Main streaming pipeline"""
    logger.info("Starting Smart City Streaming Pipeline with Latency Tracking")
    
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    # Traffic Stream
    logger.info("Setting up traffic stream...")
    traffic_topics = ",".join([f"traffic.zone_{i+1}" for i in range(5)])
    traffic_raw = get_kafka_stream(spark, traffic_topics)
    traffic_processed = process_traffic_stream(traffic_raw)
    
    traffic_query = traffic_processed.writeStream \
        .foreachBatch(lambda df, id: write_to_influxdb(df, id, "traffic")) \
        .outputMode("update") \
        .trigger(processingTime="10 seconds") \
        .start()
    
    # Air Quality Stream
    logger.info("Setting up air quality stream...")
    air_topics = ",".join([f"air_quality.zone_{i+1}" for i in range(5)])
    air_raw = get_kafka_stream(spark, air_topics)
    air_processed = process_air_stream(air_raw)
    
    air_query = air_processed.writeStream \
        .foreachBatch(lambda df, id: write_to_influxdb(df, id, "air_quality")) \
        .outputMode("update") \
        .trigger(processingTime="10 seconds") \
        .start()
    
    # Weather Stream
    logger.info("Setting up weather stream...")
    weather_topics = ",".join([f"weather.zone_{i+1}" for i in range(5)])
    weather_raw = get_kafka_stream(spark, weather_topics)
    weather_processed = process_weather_stream(weather_raw)
    
    weather_query = weather_processed.writeStream \
        .foreachBatch(lambda df, id: write_to_influxdb(df, id, "weather")) \
        .outputMode("update") \
        .trigger(processingTime="10 seconds") \
        .start()
    
    logger.info("All streams started successfully with latency tracking")
    
    # Wait for termination
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
