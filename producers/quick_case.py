"""
Quick Case Publisher
====================
Publish a single case quickly for testing
"""

from kafka import KafkaProducer
import json
from datetime import datetime
import sys

BROKER = 'localhost:9092'
TOPIC = 'cases'

def quick_publish(case_id, defendant, charge, evidence):
    producer = KafkaProducer(
        bootstrap_servers=[BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    case = {
        'case_id': case_id,
        'defendant': defendant,
        'charge': charge,
        'evidence': evidence,
        'timestamp': datetime.now().isoformat(),
        'status': 'pending'
    }
    
    print(f"📤 Publishing: {case_id}")
    result = producer.send(TOPIC, case).get(timeout=10)
    print(f"✅ Published to offset {result.offset}")
    
    producer.close()

if __name__ == "__main__":
    quick_publish(
        'CASE-004',
        'David Wilson',
        'Hardcoded credentials in code',
        'API keys and passwords found in Git history. Exposed to public repo for 3 days.'
    )
