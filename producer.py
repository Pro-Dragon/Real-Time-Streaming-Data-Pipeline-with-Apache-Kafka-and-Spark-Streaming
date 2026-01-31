import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

PAGES = ["/", "/home", "/products", "/cart", "/checkout", "/profile"]
EVENT_TYPES = ["page_view", "click"]


def iso_now():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def iso_past(minutes):
    return (datetime.now(timezone.utc) - timedelta(minutes=minutes)).replace(microsecond=0).isoformat().replace(
        "+00:00", "Z"
    )


def main():
    parser = argparse.ArgumentParser(description="Kafka user activity producer")
    parser.add_argument("--bootstrap", default="localhost:29092")
    parser.add_argument("--topic", default="user_activity")
    parser.add_argument("--rate", type=float, default=2.0, help="events per second")
    parser.add_argument("--late-every", type=int, default=30, help="send a late event every N events")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    user_ids = [f"user_{i:03d}" for i in range(1, 51)]
    active_sessions = {}
    count = 0

    try:
        while True:
            user_id = random.choice(user_ids)
            page_url = random.choice(PAGES)

            event_type = random.choice(EVENT_TYPES)
            if user_id not in active_sessions and random.random() < 0.05:
                event_type = "session_start"
                active_sessions[user_id] = datetime.now(timezone.utc)
            elif user_id in active_sessions and random.random() < 0.05:
                event_type = "session_end"
                active_sessions.pop(user_id, None)

            count += 1
            event_time = iso_now()
            if args.late_every > 0 and count % args.late_every == 0:
                event_time = iso_past(3)

            event = {
                "event_time": event_time,
                "user_id": user_id,
                "page_url": page_url,
                "event_type": event_type,
            }

            producer.send(args.topic, value=event)
            producer.flush()
            time.sleep(max(0.0, 1.0 / args.rate))
    except KeyboardInterrupt:
        pass
    finally:
        producer.close()


if __name__ == "__main__":
    main()
