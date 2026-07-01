#!/bin/bash
KAFKA_DIR="kafka_2.13-3.6.1"

echo "🚀 Starting Kafka Broker..."
echo "Port: 9092"
echo ""
echo "⚠️  Make sure Zookeeper is running first!"
echo ""
$KAFKA_DIR/bin/kafka-server-start.sh $KAFKA_DIR/config/server.properties
