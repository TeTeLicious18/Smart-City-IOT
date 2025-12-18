#!/bin/bash

# Smart City IoT - Start Script
# Starts all services, simulation, and Spark processing

set -e

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${GREEN}======================================"
echo "Smart City IoT - Starting Services"
echo -e "======================================${NC}"

# Change to project directory
cd ~/smart-city-iot

# Start Docker containers
echo -e "\n${YELLOW}[1/6] Starting Docker containers...${NC}"
docker-compose up -d

# Wait for services to be ready
echo -e "\n${YELLOW}[2/6] Waiting for services to start (120 seconds)...${NC}"
echo "This ensures Kafka is fully ready."
sleep 120

# Verify services are running
echo -e "\n${YELLOW}[3/6] Verifying services...${NC}"
docker-compose ps

# Check if all services are up
if docker-compose ps | grep -q "Exit"; then
    echo -e "${RED}ERROR: Some services failed to start!${NC}"
    docker-compose ps
    exit 1
fi

# Install influxdb-client in Spark if not already installed
echo -e "\n${YELLOW}[4/6] Ensuring Spark has required Python packages...${NC}"
docker exec spark-master pip install influxdb-client --quiet 2>/dev/null || true

# Start Spark processing in background
echo -e "\n${YELLOW}[5/6] Starting Spark streaming job...${NC}"
docker exec -d spark-master /opt/spark/bin/spark-submit \
  --master spark://spark:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  --conf spark.jars.ivy=/tmp/.ivy \
  /opt/spark/apps/spark_streaming.py

echo "Waiting 10 seconds for Spark to initialize..."
sleep 10

# Activate Python environment and start simulation
echo -e "\n${YELLOW}[6/6] Starting IoT simulation...${NC}"

# Check if venv exists
if [ ! -d "venv" ]; then
    echo -e "${RED}ERROR: Virtual environment not found!${NC}"
    echo "Please run: python3 -m venv venv && source venv/bin/activate && pip install kafka-python-ng influxdb-client pyspark"
    exit 1
fi

# Activate venv and run simulation
source venv/bin/activate

echo -e "\n${GREEN}======================================"
echo "All Services Started Successfully!"
echo -e "======================================${NC}"
echo ""
echo "Service URLs:"
echo "  Grafana:    http://localhost:3000 (admin/admin)"
echo "  Spark UI:   http://localhost:8080"
echo "  InfluxDB:   http://localhost:8086"
echo ""
echo -e "${GREEN}Starting simulation with 100 devices across 5 zones...${NC}"
echo -e "${YELLOW}Press Ctrl+C to stop the simulation${NC}"
echo ""

# Run simulation (foreground - keeps terminal open)
python3 simulation.py --devices 100 --zones 5

# If user stops simulation, deactivate venv
deactivate
