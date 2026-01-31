#!/usr/bin/env python3
"""Simple script to send a few test events to Kafka for pipeline validation."""

from kafka import KafkaProducer
from datetime import datetime, timezone
import json
import time

def main():
    producer = KafkaProducer(
        bootstrap_servers='localhost:29092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    print("Sending 10 test events...")
    
    for i in range(10):
        event = {
            'event_time': datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
            'user_id': f'user_{i % 3}',
            'page_url': ['/home', '/products', '/checkout'][i % 3],
            'event_type': 'page_view'
        }
        
        producer.send('user_activity', value=event)
        print(f"Sent event {i+1}: {event}")
        time.sleep(0.5)
    
    producer.flush()
    producer.close()
    print("\n✓ All events sent successfully!")

if __name__ == '__main__':
    main()
