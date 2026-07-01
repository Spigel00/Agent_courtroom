"""
Case Producer - Step 2
=======================

This script creates courtroom cases and publishes them to Kafka.

WHY KAFKA HERE?
===============
Without Kafka:
- You'd need a REST API endpoint for each agent
- Agents must be online when you send the case
- If an agent crashes, the case is lost
- No way to replay old cases

With Kafka:
- "Fire and forget" - publish the case and move on
- Agents can be offline - they'll catch up when they restart
- Cases are persisted - can replay anytime
- Complete decoupling - producer doesn't know about agents

WHAT'S HAPPENING?
=================
1. We create a case (JSON object)
2. Send it to the "cases" topic
3. Kafka stores it permanently
4. ANY agent can consume it (now or later!)
"""

from kafka import KafkaProducer
import json
import time
from datetime import datetime

BROKER = 'localhost:9092'
TOPIC = 'cases'

class CaseProducer:
    def __init__(self):
        """
        KafkaProducer = Client that SENDS messages to Kafka
        
        value_serializer: Converts Python dict → JSON → bytes
        (Kafka stores everything as bytes)
        """
        print("🔌 Connecting to Kafka...")
        self.producer = KafkaProducer(
            bootstrap_servers=[BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("✅ Connected to Kafka broker\n")
    
    def create_case(self, case_id, defendant, charge, evidence):
        """Create a courtroom case with all necessary details"""
        return {
            'case_id': case_id,
            'defendant': defendant,
            'charge': charge,
            'evidence': evidence,
            'timestamp': datetime.now().isoformat(),
            'status': 'pending'
        }
    
    def publish_case(self, case):
        """
        Send case to Kafka's "cases" topic
        
        KEY INSIGHT:
        This is ASYNCHRONOUS. We send and move on.
        We don't wait for agents to process it!
        """
        print(f"📤 Publishing case: {case['case_id']}")
        print(f"   Defendant: {case['defendant']}")
        print(f"   Charge: {case['charge']}")
        
        # Send to Kafka
        future = self.producer.send(TOPIC, case)
        
        # Wait for confirmation (optional, but good for learning)
        result = future.get(timeout=10)
        
        print(f"   ✅ Stored in Kafka!")
        print(f"   📍 Topic: {result.topic}")
        print(f"   📍 Partition: {result.partition}")
        print(f"   📍 Offset: {result.offset}")
        print()
        
        return result
    
    def close(self):
        """Ensure all messages are sent before closing"""
        self.producer.flush()
        self.producer.close()
        print("🔒 Producer closed")


def main():
    print("=" * 60)
    print("🏛️  KAFKA COURTROOM - Case Producer")
    print("=" * 60)
    print()
    
    producer = CaseProducer()
    
    # Sample cases for our courtroom
    sample_cases = [
        {
            'case_id': 'CASE-001',
            'defendant': 'Alice Smith',
            'charge': 'Unauthorized access to production database',
            'evidence': 'Logs show access at 2AM without approval. Changed critical configuration.'
        },
        {
            'case_id': 'CASE-002',
            'defendant': 'Bob Johnson',
            'charge': 'Deploying to production on Friday evening',
            'evidence': 'Deployed untested code at 5:30 PM Friday. Caused 2-hour outage.'
        },
        {
            'case_id': 'CASE-003',
            'defendant': 'Carol Davis',
            'charge': 'Committing directly to main branch',
            'evidence': 'Bypassed code review. Broke CI/CD pipeline for entire team.'
        }
    ]
    
    print("📋 Publishing cases to Kafka...")
    print()
    
    for case_data in sample_cases:
        case = producer.create_case(**case_data)
        producer.publish_case(case)
        time.sleep(0.5)  # Small delay for readability
    
    producer.close()
    
    print("=" * 60)
    print("✅ All cases published!")
    print("=" * 60)
    print()
    print("💡 WHAT JUST HAPPENED?")
    print("   • Cases are now in Kafka's 'cases' topic")
    print("   • They'll stay there until we delete them")
    print("   • Agents can read them ANYTIME (even if they start later)")
    print("   • We can publish more cases without restarting agents")
    print()
    print("🔑 KEY INSIGHT:")
    print("   Without Kafka: Producer → [Network] → Agent (must be online)")
    print("   With Kafka:    Producer → [Kafka Topic] ← Agent (reads when ready)")
    print()
    print("📚 NEXT: Build the Prosecutor agent to consume these cases!")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⚠️  Interrupted by user")
    except Exception as e:
        print(f"\n❌ Error: {e}")
        print("\n🔧 Make sure Kafka is running:")
        print("   Terminal 1: ./start_zookeeper.sh")
        print("   Terminal 2: ./start_kafka.sh")
