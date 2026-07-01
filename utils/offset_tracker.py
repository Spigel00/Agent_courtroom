"""
Offset Tracker Viewer
=====================

Shows which offsets consumer groups have processed.
This demonstrates how Kafka tracks progress!
"""

from kafka import KafkaAdminClient, KafkaConsumer
from kafka.structs import TopicPartition
import sys

BROKER = 'localhost:9092'

def view_consumer_group_offsets(group_id, topic):
    """
    Shows where a consumer group is in reading a topic
    
    This is HOW Kafka enables restartability!
    """
    
    print(f"🔍 Consumer Group: '{group_id}'")
    print(f"📚 Topic: '{topic}'")
    print("=" * 60)
    
    # Create a consumer to check committed offsets
    consumer = KafkaConsumer(
        bootstrap_servers=[BROKER],
        group_id=group_id
    )
    
    # Get topic partitions
    partitions = consumer.partitions_for_topic(topic)
    
    if not partitions:
        print(f"❌ Topic '{topic}' not found or has no partitions")
        consumer.close()
        return
    
    print(f"\n📊 Offset Status:\n")
    
    for partition_num in partitions:
        tp = TopicPartition(topic, partition_num)
        
        # Get committed offset (where consumer left off)
        committed = consumer.committed(tp)
        
        # Get end offset (total messages in partition)
        consumer.assign([tp])
        consumer.seek_to_end(tp)
        end_offset = consumer.position(tp)
        
        print(f"Partition {partition_num}:")
        print(f"  ├─ Last Committed Offset: {committed}")
        print(f"  ├─ End Offset (total msgs): {end_offset}")
        
        if committed is None:
            print(f"  └─ Status: ⚠️  Never consumed by this group")
        elif committed >= end_offset:
            print(f"  └─ Status: ✅ All caught up!")
        else:
            lag = end_offset - committed
            print(f"  └─ Status: ⏳ Lagging by {lag} message(s)")
        print()
    
    consumer.close()
    
    print("=" * 60)
    print("\n💡 KEY INSIGHT:")
    print("   Kafka remembers where each consumer group stopped.")
    print("   If the agent crashes and restarts, it picks up")
    print("   from the last committed offset - NO DUPLICATES!")
    print()
    print("   This is impossible with traditional REST APIs.")


if __name__ == "__main__":
    group = sys.argv[1] if len(sys.argv) > 1 else 'prosecutor-group'
    topic = sys.argv[2] if len(sys.argv) > 2 else 'cases'
    
    try:
        view_consumer_group_offsets(group, topic)
    except Exception as e:
        print(f"\n❌ Error: {e}")
        print("\nUsage: python offset_tracker.py [group_id] [topic]")
        print("Example: python offset_tracker.py prosecutor-group cases")
