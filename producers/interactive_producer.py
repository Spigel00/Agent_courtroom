"""
Interactive Case Producer
==========================

Create your own courtroom cases on the fly!
"""

from kafka import KafkaProducer
import json
from datetime import datetime

BROKER = 'localhost:9092'
TOPIC = 'cases'

def main():
    print("🏛️  KAFKA COURTROOM - Interactive Case Creator")
    print("=" * 60)
    
    producer = KafkaProducer(
        bootstrap_servers=[BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    print("\n✅ Connected to Kafka\n")
    print("Create a new case (Ctrl+C to quit):")
    print("-" * 60)
    
    try:
        case_id = input("Case ID (e.g., CASE-004): ").strip()
        defendant = input("Defendant name: ").strip()
        charge = input("Charge: ").strip()
        evidence = input("Evidence: ").strip()
        
        case = {
            'case_id': case_id,
            'defendant': defendant,
            'charge': charge,
            'evidence': evidence,
            'timestamp': datetime.now().isoformat(),
            'status': 'pending'
        }
        
        print(f"\n📤 Publishing case {case_id}...")
        result = producer.send(TOPIC, case).get(timeout=10)
        
        print(f"✅ Case published successfully!")
        print(f"   Partition: {result.partition} | Offset: {result.offset}")
        
    except KeyboardInterrupt:
        print("\n\n👋 Exiting...")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
