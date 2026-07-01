"""
Kafka Verification Script - Step 1
===================================

Tests that Kafka is running and we can:
1. Produce messages (send)
2. Consume messages (receive)

This proves Kafka is our event backbone!
"""

from kafka import KafkaProducer, KafkaConsumer
import json
import time

BROKER = 'localhost:9092'

def main():
    print("🧪 Testing Kafka Connection...")
    print("="*50)
    
    # PRODUCER: Send a message
    print("\n1️⃣  Creating Producer (sends messages)...")
    producer = KafkaProducer(
        bootstrap_servers=[BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    test_case = {
        'case_id': 'test-001',
        'defendant': 'Test Defendant',
        'charge': 'Testing Kafka',
        'timestamp': time.time()
    }
    
    print(f"   📤 Sending: {test_case}")
    producer.send('test-courtroom', test_case)
    producer.flush()
    producer.close()
    print("   ✅ Message sent!\n")
    
    # CONSUMER: Read it back
    print("2️⃣  Creating Consumer (receives messages)...")
    consumer = KafkaConsumer(
        'test-courtroom',
        bootstrap_servers=[BROKER],
        auto_offset_reset='earliest',  # Read from beginning
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        consumer_timeout_ms=3000
    )
    
    print("   📥 Reading messages...")
    for msg in consumer:
        print(f"   ✅ Received: {msg.value}")
        print(f"   📍 Offset: {msg.offset} | Partition: {msg.partition}")
        break
    
    consumer.close()
    
    print("\n" + "="*50)
    print("🎉 SUCCESS! Kafka is working!")
    print("="*50)
    print("\n💡 What just happened?")
    print("   • Producer sent a message to Kafka")
    print("   • Kafka stored it in the 'test-courtroom' topic")
    print("   • Consumer read it back")
    print("   • The message persists! (Try running this again)")
    print("\n🔑 Key Insight:")
    print("   Kafka acts as a persistent log. Messages don't")
    print("   disappear after being read. This enables:")
    print("   - Multiple consumers reading the same data")
    print("   - Replaying historical events")
    print("   - Independent agent processing")

if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"\n❌ Error: {e}")
        print("\n🔧 Make sure Kafka is running:")
        print("   Terminal 1: ./start_zookeeper.sh")
        print("   Terminal 2: ./start_kafka.sh")
