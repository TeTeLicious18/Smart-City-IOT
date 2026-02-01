#!/bin/bash

# Smart City IoT - Stop Script
# Stops all services cleanly

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

echo -e "${GREEN}======================================"
echo "Smart City IoT - Stopping Services"
echo -e "======================================${NC}"

# Change to project directory
cd ~/smart-city-iot

# Stop Spark job if running
echo -e "\n${YELLOW}[1/3] Stopping Spark streaming job...${NC}"
docker exec spark-master pkill -f spark_streaming.py 2>/dev/null || echo "  (Spark job not running)"

# Stop Docker containers
echo -e "\n${YELLOW}[2/3] Stopping Docker containers...${NC}"
docker-compose down

# Verify containers are stopped
echo -e "\n${YELLOW}[3/3] Verifying shutdown...${NC}"
docker-compose ps

echo -e "\n${GREEN}======================================"
echo "All Services Stopped Successfully!"
echo -e "======================================${NC}"
echo ""
echo "Notes:"
echo "  - All containers are stopped"
echo "  - Data is preserved in Docker volumes"
echo "  - Run './start_simulation.sh' to restart"
echo ""
