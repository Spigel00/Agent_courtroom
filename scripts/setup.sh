#!/bin/bash
# Quick setup script for Kafka Courtroom project

set -e

KAFKA_VERSION="3.6.1"
SCALA_VERSION="2.13"
KAFKA_DIR="kafka_${SCALA_VERSION}-${KAFKA_VERSION}"

echo "🏛️  Kafka Courtroom Setup"
echo "=========================="
echo ""

# Download Kafka if not present
if [ -d "$KAFKA_DIR" ]; then
    echo "✅ Kafka already downloaded"
else
    echo "📥 Downloading Apache Kafka ${KAFKA_VERSION}..."
    wget -q --show-progress "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/${KAFKA_DIR}.tgz"
    tar -xzf "${KAFKA_DIR}.tgz"
    rm "${KAFKA_DIR}.tgz"
    echo "✅ Kafka downloaded"
fi

echo ""
echo "🚀 Ready to start!"
echo ""
echo "Next steps:"
echo "  1. Terminal 1: ./start_zookeeper.sh"
echo "  2. Terminal 2: ./start_kafka.sh"
echo "  3. Terminal 3: source venv/bin/activate && python verify_kafka.py"
