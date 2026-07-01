#!/bin/bash
KAFKA_DIR="kafka_2.13-3.6.1"

echo "🔧 Starting Zookeeper (Kafka's coordinator)..."
echo "Port: 2181"
echo ""
$KAFKA_DIR/bin/zookeeper-server-start.sh $KAFKA_DIR/config/zookeeper.properties
