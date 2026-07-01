"""
Topic Viewer - Peek into Kafka topics
======================================

This shows what's stored in Kafka.
Demonstrates message persistence!
"""

from kafka import KafkaConsumer
import json

BROKER = 'localhost:9092'

def view_topic(topic_name):
    """Read all messages from a topic (from the beginning)"""
    
    print(f"🔍 Reading topic: '{topic_name}'")
    print("=" * 60)
    
    consumer = KafkaConsumer(
        topic_name,
        bootstrap_servers=[BROKER],
        auto_offset_reset='earliest',  # Start from the BEGINNING
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        consumer_timeout_ms=3000  # Stop after 3 seconds of no messages
    )
    
    message_count = 0
    
    for message in consumer:
        message_count += 1
        print(f"\n📨 Message #{message_count}")
        print(f"   Offset: {message.offset}")
        print(f"   Partition: {message.partition}")
        print(f"   Timestamp: {message.timestamp}")
        print(f"   Value: {json.dumps(message.value, indent=2)}")
    
    consumer.close()
    
    print("\n" + "=" * 60)
    print(f"✅ Total messages in '{topic_name}': {message_count}")
    print("=" * 60)
    
    if message_count == 0:
        print("💡 Topic is empty or doesn't exist yet")
    else:
        print(f"\n💡 KEY INSIGHT:")
        print(f"   These {message_count} messages are PERSISTED in Kafka.")
        print(f"   Run this script again - you'll see the same messages!")
        print(f"   This is different from REST APIs where responses disappear.")


if __name__ == "__main__":
    import sys
    
    topic = sys.argv[1] if len(sys.argv) > 1 else 'cases'
    
    try:
        view_topic(topic)
    except Exception as e:
        print(f"\n❌ Error: {e}")
        print("\nUsage: python view_topic.py [topic_name]")
        print("Example: python view_topic.py cases")
