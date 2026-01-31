#!/usr/bin/env python3
"""Test script to validate session tracking with session_start and session_end events."""

from kafka import KafkaProducer
from datetime import datetime, timezone, timedelta
import json
import time

def main():
    producer = KafkaProducer(
        bootstrap_servers='localhost:29092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    print("Testing Session Tracking...")
    print("=" * 60)
    
    # Test 1: Normal session lifecycle
    print("\n1. Sending normal session lifecycle for user_test1...")
    now = datetime.now(timezone.utc)
    
    events = [
        {
            'event_time': now.isoformat().replace('+00:00', 'Z'),
            'user_id': 'user_test1',
            'page_url': '/home',
            'event_type': 'session_start'
        },
        {
            'event_time': (now + timedelta(seconds=5)).isoformat().replace('+00:00', 'Z'),
            'user_id': 'user_test1',
            'page_url': '/products',
            'event_type': 'page_view'
        },
        {
            'event_time': (now + timedelta(seconds=30)).isoformat().replace('+00:00', 'Z'),
            'user_id': 'user_test1',
            'page_url': '/checkout',
            'event_type': 'session_end'
        }
    ]
    
    for event in events:
        producer.send('user_activity', value=event)
        print(f"  ✓ Sent: {event['event_type']} at {event['event_time']}")
        time.sleep(1)
    
    # Test 2: Multiple concurrent sessions
    print("\n2. Sending concurrent sessions for 3 users...")
    base_time = datetime.now(timezone.utc)
    
    for i in range(3):
        user_id = f'user_test{i+2}'
        start_event = {
            'event_time': (base_time + timedelta(seconds=i*2)).isoformat().replace('+00:00', 'Z'),
            'user_id': user_id,
            'page_url': '/home',
            'event_type': 'session_start'
        }
        producer.send('user_activity', value=start_event)
        print(f"  ✓ {user_id}: session_start")
        time.sleep(0.5)
    
    # Add some activity
    time.sleep(2)
    for i in range(3):
        user_id = f'user_test{i+2}'
        end_event = {
            'event_time': (base_time + timedelta(seconds=20+i*2)).isoformat().replace('+00:00', 'Z'),
            'user_id': user_id,
            'page_url': '/logout',
            'event_type': 'session_end'
        }
        producer.send('user_activity', value=end_event)
        print(f"  ✓ {user_id}: session_end")
        time.sleep(0.5)
    
    # Test 3: Late event (should be dropped by watermark)
    print("\n3. Sending late event (3 minutes old - should be dropped)...")
    late_event = {
        'event_time': (datetime.now(timezone.utc) - timedelta(minutes=3)).isoformat().replace('+00:00', 'Z'),
        'user_id': 'user_late',
        'page_url': '/home',
        'event_type': 'session_start'
    }
    producer.send('user_activity', value=late_event)
    print(f"  ✓ Sent late event: {late_event['event_time']}")
    
    producer.flush()
    producer.close()
    
    print("\n" + "=" * 60)
    print("✓ All test events sent!")
    print("\nWait 20-30 seconds, then check:")
    print("  docker exec db psql -U user -d stream_data -c \"SELECT * FROM user_sessions ORDER BY session_start_time DESC LIMIT 5;\"")

if __name__ == '__main__':
    main()
