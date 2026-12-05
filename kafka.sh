#!/bin/bash

source .env

BROKER="${BIGDATA_KAFKA_HOST}:${BIGDATA_KAFKA_PORT}"

echo "Deleting topics..."
docker exec kafka-bd-2024 /opt/kafka/bin/kafka-topics.sh --delete --topic vehicle_positions --bootstrap-server "$BROKER" 2>/dev/null || true

sleep 5

echo "Recreating topics..."
docker exec kafka-bd-2024 /opt/kafka/bin/kafka-topics.sh --create --topic vehicle_positions --bootstrap-server "$BROKER" --partitions 1 --replication-factor 1

echo "Done."