"""
02_pubsub_to_bronze.py
=======================
Dataproc Job 1 — Pub/Sub → Spanner Bronze

FIXED: Uses Python Pub/Sub client directly (no Spark streaming connector needed).
Spark readStream.format("pubsub") does not exist in open-source Spark 3.x.

What it does:
  Polls Pub/Sub subscription in a loop
  For each batch of messages:
    - Parses JSON payload
    - Writes raw event to Spanner consent_bronze
    - Acknowledges messages
  Runs until Ctrl+C or --run_once flag

No JAR needed — uses google-cloud-pubsub + google-cloud-spanner Python SDKs
both pre-installed on Dataproc 2.1 clusters.
"""
import argparse
import json
import logging
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1, spanner

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("pubsub-to-bronze")

running = True

def handle_stop(sig, frame):
    global running
    logger.info("Stop signal received — shutting down cleanly")
    running = False

signal.signal(signal.SIGINT,  handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def get_spanner_db(project, instance, database):
    return spanner.Client(project=project) \
                  .instance(instance) \
                  .database(database)


def process_batch(messages, spanner_db, batch_id):
    """Parse messages and write to Spanner Bronze."""
    writes = []
    ack_ids = []

    for msg in messages:
        try:
            payload_str = msg.message.data.decode("utf-8")
            payload     = json.loads(payload_str)

            event_id      = payload.get("event_id", str(uuid.uuid4()))
            division_code = int(
                payload.get("metadata", {}).get("division_code", 26)
            )
            source = payload.get("metadata", {}).get("source", "SHOPIFY")

            writes.append((
                event_id,
                spanner.COMMIT_TIMESTAMP,
                source,
                division_code,
                json.dumps(payload),
            ))
            ack_ids.append(msg.ack_id)

        except Exception as e:
            logger.error(f"[Batch {batch_id}] Parse error: {e}")
            ack_ids.append(msg.ack_id)  # ack bad messages to avoid redelivery

    if writes:
        with spanner_db.batch() as batch:
            batch.insert_or_update(
                table="consent_bronze",
                columns=[
                    "event_id",
                    "received_at",
                    "source",
                    "division_code",
                    "payload",
                ],
                values=writes
            )
        logger.info(
            f"[Batch {batch_id}] "
            f"Written {len(writes)} rows → Spanner consent_bronze ✅"
        )

    return ack_ids


def main():
    parser = argparse.ArgumentParser(
        description="Pub/Sub → Spanner Bronze"
    )
    parser.add_argument("--project",           required=True)
    parser.add_argument("--bucket",            default="elc-spanner-poc")
    parser.add_argument("--subscription",      default="elc-cdp-consent-sub")
    parser.add_argument("--spanner_instance",  default="elc-cdp-spanner")
    parser.add_argument("--spanner_db",        default="consent-db")
    parser.add_argument("--checkpoint_path",   default="gs://elc-spanner-poc/checkpoints/pubsub_to_bronze")
    parser.add_argument("--trigger_seconds",   type=int, default=10)
    parser.add_argument("--max_messages",      type=int, default=50)
    parser.add_argument("--run_once",          action="store_true")
    args = parser.parse_args()

    subscriber = pubsub_v1.SubscriberClient()
    sub_path   = subscriber.subscription_path(
        args.project, args.subscription
    )
    db = get_spanner_db(
        args.project, args.spanner_instance, args.spanner_db
    )

    logger.info(f"Reading from: {sub_path}")
    logger.info(
        f"Writing to: Spanner "
        f"{args.spanner_instance}/{args.spanner_db}/consent_bronze"
    )
    logger.info(
        f"Poll interval: {args.trigger_seconds}s | "
        f"Max messages per batch: {args.max_messages}"
    )

    batch_id    = 0
    total_wrote = 0

    while running:
        batch_id += 1

        try:
            response = subscriber.pull(
                request={
                    "subscription": sub_path,
                    "max_messages": args.max_messages,
                }
            )
            messages = response.received_messages

            if messages:
                ack_ids = process_batch(messages, db, batch_id)
                total_wrote += len(messages)

                # Acknowledge processed messages
                subscriber.acknowledge(
                    request={
                        "subscription": sub_path,
                        "ack_ids": ack_ids,
                    }
                )
                logger.info(
                    f"[Batch {batch_id}] "
                    f"Acknowledged {len(ack_ids)} messages | "
                    f"Total so far: {total_wrote}"
                )
            else:
                logger.info(
                    f"[Batch {batch_id}] "
                    f"No messages — sleeping {args.trigger_seconds}s"
                )

        except Exception as e:
            logger.error(f"[Batch {batch_id}] Error: {e}", exc_info=True)

        if args.run_once:
            logger.info(f"--run_once: done. Total wrote: {total_wrote}")
            break

        time.sleep(args.trigger_seconds)

    logger.info(f"✅ Pub/Sub → Bronze complete. Total: {total_wrote} rows")


if __name__ == "__main__":
    main()
