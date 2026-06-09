"""
02_pubsub_to_bronze.py
=======================
Dataproc Job 1 — Pub/Sub → Spanner Bronze

What it does:
  Reads from Pub/Sub subscription using Spark Structured Streaming
  For each micro-batch (foreachBatch):
    - Parses message payload
    - Writes raw JSON to Spanner consent_bronze table
    - Stores event_id, received_at, source, division_code, payload JSON

Spanner Bronze schema:
  event_id        STRING(36)   PK  — UUID from event
  received_at     TIMESTAMP        — commit timestamp
  source          STRING(50)       — SHOPIFY, BRAZE etc
  division_code   INT64            — brand code
  payload         JSON             — raw event as-is

Key design:
  No transformation — raw payload stored exactly as received
  This is intentional to prove JSON storage + later extraction
"""
import argparse
import json
import logging
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from google.cloud import spanner

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("pubsub-to-bronze")


def get_spark(project: str, bucket: str) -> SparkSession:
    return SparkSession.builder \
        .appName("ELC-Spanner-PubSub-to-Bronze") \
        .config("temporaryGcsBucket", bucket) \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.adaptive.enabled", "false") \
        .getOrCreate()


def get_spanner_db(project: str, instance: str, database: str):
    client = spanner.Client(project=project)
    return client.instance(instance).database(database)


def make_batch_handler(spanner_db, subscription: str):

    def write_to_bronze(batch_df, batch_id: int):
        try:
            count = batch_df.count()
            logger.info(
                f"[Batch {batch_id}] Messages received: {count}"
            )
            if count == 0:
                return

            # Collect rows to driver
            # Note: batch sizes are small (Pub/Sub micro-batch)
            rows = batch_df.select(
                "data", "messageId", "publishTime", "attributes"
            ).collect()

            writes = []
            errors = 0

            for row in rows:
                try:
                    # Parse JSON payload
                    payload_str = row.data.decode("utf-8") \
                        if isinstance(row.data, bytes) \
                        else row.data

                    payload = json.loads(payload_str)

                    event_id      = payload.get(
                        "event_id", str(row.messageId)
                    )
                    division_code = int(
                        payload.get("metadata", {})
                               .get("division_code", 26)
                    )
                    source = payload.get(
                        "metadata", {}
                    ).get("source", "SHOPIFY")

                    writes.append((
                        event_id,
                        spanner.COMMIT_TIMESTAMP,  # auto timestamp
                        source,
                        division_code,
                        json.dumps(payload),        # raw JSON stored
                    ))

                except Exception as row_err:
                    errors += 1
                    logger.error(
                        f"[Batch {batch_id}] "
                        f"Row parse error: {row_err}"
                    )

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
                    f"Written {len(writes)} rows → "
                    f"Spanner consent_bronze ✅"
                    f" | Errors: {errors}"
                )
            else:
                logger.warning(
                    f"[Batch {batch_id}] No valid rows to write"
                )

        except Exception as e:
            logger.error(
                f"[Batch {batch_id}] Fatal: {e}",
                exc_info=True
            )
            raise

    return write_to_bronze


def main():
    parser = argparse.ArgumentParser(
        description="Pub/Sub → Spanner Bronze (Dataproc)"
    )
    parser.add_argument("--project",          required=True)
    parser.add_argument("--bucket",           required=True)
    parser.add_argument("--subscription",
                        default="elc-cdp-consent-sub")
    parser.add_argument("--spanner_instance",
                        default="elc-cdp-spanner")
    parser.add_argument("--spanner_db",
                        default="consent-db")
    parser.add_argument("--checkpoint_path",
                        default="gs://elc-spanner-poc/checkpoints/pubsub_to_bronze")
    parser.add_argument("--trigger_seconds",  type=int, default=10)
    args = parser.parse_args()

    spark  = get_spark(args.project, args.bucket)
    db     = get_spanner_db(
        args.project, args.spanner_instance, args.spanner_db
    )

    # Full subscription path
    subscription_path = (
        f"projects/{args.project}"
        f"/subscriptions/{args.subscription}"
    )

    logger.info(f"Reading from: {subscription_path}")
    logger.info(
        f"Writing to: Spanner "
        f"{args.spanner_instance}/{args.spanner_db}/consent_bronze"
    )

    # Read from Pub/Sub as stream
    df = spark.readStream \
        .format("pubsub") \
        .option("pubsub.project",      args.project) \
        .option("pubsub.subscription", args.subscription) \
        .load()

    query = df.writeStream \
        .outputMode("append") \
        .option("checkpointLocation", args.checkpoint_path) \
        .trigger(processingTime=f"{args.trigger_seconds} seconds") \
        .foreachBatch(
            make_batch_handler(db, subscription_path)
        ) \
        .start()

    logger.info("✅ Pub/Sub → Bronze streaming started")
    query.awaitTermination()


if __name__ == "__main__":
    main()
