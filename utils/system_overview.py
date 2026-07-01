"""
System Overview
===============

Shows the complete state of our Kafka courtroom system
"""

from kafka import KafkaConsumer
import json

BROKER = 'localhost:9092'

def count_messages(topic):
    """Count messages in a topic"""
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=[BROKER],
            auto_offset_reset='earliest',
            consumer_timeout_ms=2000,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        count = sum(1 for _ in consumer)
        consumer.close()
        return count
    except:
        return 0

def check_consumer_group_offset(group_id, topic):
    """Check where a consumer group is"""
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=[BROKER],
            group_id=group_id
        )
        from kafka.structs import TopicPartition
        partitions = consumer.partitions_for_topic(topic)
        if partitions:
            tp = TopicPartition(topic, 0)
            committed = consumer.committed(tp)
            consumer.close()
            return committed if committed else 0
        consumer.close()
        return 0
    except:
        return 0

def main():
    print()
    print("╔" + "═" * 58 + "╗")
    print("║" + " " * 12 + "🏛️  KAFKA COURTROOM SYSTEM" + " " * 18 + "║")
    print("╚" + "═" * 58 + "╝")
    print()
    
    # Topic overview
    print("📊 TOPIC OVERVIEW")
    print("=" * 60)
    
    topics = [
        ('cases', '📋 Cases'),
        ('prosecution_arguments', '⚖️  Prosecution Arguments'),
        ('defense_arguments', '🛡️  Defense Arguments'),
        ('verdicts', '⚖️  Verdicts')
    ]
    
    for topic_name, label in topics:
        count = count_messages(topic_name)
        print(f"{label:30} {count:>3} messages")
    
    print()
    print("👥 CONSUMER GROUPS")
    print("=" * 60)
    
    prosecutor_offset = check_consumer_group_offset('prosecutor-group', 'cases')
    defense_offset = check_consumer_group_offset('defense-group', 'cases')
    
    total_cases = count_messages('cases')
    
    print(f"Prosecutor Group:")
    print(f"  ├─ Last committed offset: {prosecutor_offset}")
    print(f"  ├─ Total messages: {total_cases}")
    print(f"  └─ Status: {'✅ Caught up' if prosecutor_offset >= total_cases else f'⏳ Lagging by {total_cases - prosecutor_offset}'}")
    print()
    print(f"Defense Group:")
    print(f"  ├─ Last committed offset: {defense_offset}")
    print(f"  ├─ Total messages: {total_cases}")
    print(f"  └─ Status: {'✅ Caught up' if defense_offset >= total_cases else f'⏳ Lagging by {total_cases - defense_offset}'}")
    
    print()
    print("🔑 KEY INSIGHT:")
    print("=" * 60)
    print("Both consumer groups read from the SAME topic ('cases'),")
    print("but maintain INDEPENDENT offsets. This is impossible")
    print("with traditional message queues where one consumer")
    print("'consumes' the message, removing it for others.")
    print()
    print("Kafka = LOG (all consumers get all messages)")
    print("Not a queue (where messages disappear after consumption)")
    print()


if __name__ == "__main__":
    main()
