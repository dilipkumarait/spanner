"""
01_simulate_events.py
======================
Generates realistic SMS consent events and publishes to Pub/Sub.
Runs CONTINUOUSLY until you press Ctrl+C.

Usage:
  python3 01_simulate_events.py \
    --project=poc-for-gcp-497606 \
    --topic=elc-cdp-consent-events \
    --interval=0.5

  --interval  seconds between events (default 0.5)
              0.1 = fast (10 events/sec)
              1.0 = slow (1 event/sec)
              2.0 = very slow (30 events/min)
"""
import argparse
import json
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1

parser = argparse.ArgumentParser()
parser.add_argument("--project",  required=True)
parser.add_argument("--topic",    default="elc-cdp-consent-events")
parser.add_argument("--interval", type=float, default=0.5,
                    help="Seconds between events (default 0.5)")
args = parser.parse_args()

publisher   = pubsub_v1.PublisherClient()
topic_path  = publisher.topic_path(args.project, args.topic)

STATES    = ["subscribed", "unsubscribed"]
LEVELS    = ["single_opt_in", "double_opt_in"]
SOURCES   = ["WEB", "SINGLE_OPT_IN_MESSAGE", "SHOPIFY_UI", "API"]
DIVISIONS = [26, 27, 28]

published = 0
running   = True

def handle_stop(sig, frame):
    global running
    print(f"\n\n⏹  Stopping... Total published: {published}")
    running = False
    sys.exit(0)

signal.signal(signal.SIGINT,  handle_stop)
signal.signal(signal.SIGTERM, handle_stop)

print(f"✅ Publishing to {topic_path}")
print(f"   Interval: {args.interval}s per event  "
      f"(~{1/args.interval:.0f} events/sec)")
print(f"   Press Ctrl+C to stop\n")

while running:
    customer_id   = str(random.randint(1000000, 9999999))
    phone         = f"+447{random.randint(700000000, 799999999)}"
    state         = random.choice(STATES)
    division_code = random.choice(DIVISIONS)
    ts            = datetime.now(timezone.utc)

    payload = {
        "event_id":   str(uuid.uuid4()),
        "event_type": "customer/update",
        "created_at": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "data": {
            "id":    customer_id,
            "phone": phone,
            "sms_marketing_consent": {
                "state":                  state,
                "opt_in_level":           random.choice(LEVELS),
                "consent_updated_at":     ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "consent_collected_from": random.choice(SOURCES),
            },
            "email_marketing_opt_in_level": random.choice(LEVELS),
        },
        "metadata": {
            "division_code": division_code,
            "region":        "UK",
            "source":        "SHOPIFY",
        }
    }

    future = publisher.publish(
        topic_path,
        data=json.dumps(payload).encode("utf-8"),
        division_code=str(division_code),
        event_type="consent_update",
        source="SHOPIFY",
    )
    future.result()   # confirm delivery

    published += 1

    # Print progress every 10 events
    if published % 10 == 0:
        print(f"  [{ts.strftime('%H:%M:%S')}] "
              f"Published {published} events | "
              f"Latest: customer={customer_id} "
              f"state={state} div={division_code}")

    time.sleep(args.interval)
