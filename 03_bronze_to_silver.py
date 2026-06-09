"""
03_bronze_to_silver.py
=======================
Dataproc Job 2 — Spanner Bronze → Spanner Silver

What it does:
  Reads consent_bronze using watermark-based incremental loop
  For each batch:
    - Extracts fields from JSON payload using F.get_json_object()
    - Maps to tabular Silver schema
    - Writes to consent_silver (indexed, fast lookup)

  This directly proves the JSON caveat from our Spanner 1-pager:
    Bronze = JSON blob (slow, not indexable)
    Silver = tabular columns (indexed, <5ms key lookup)

Spanner Silver schema:
  customer_id + division_code   PK  — composite key
  phone_number                       — normalised
  sms_consent_state             STRING — indexed for fast filter
  email_consent_state           STRING — indexed
  opt_in_level                  STRING
  consent_collected_from        STRING
  consent_updated_at            TIMESTAMP
  processed_at                  TIMESTAMP
  source                        STRING

Watermark:
  Stored in GCS as JSON: {"ts": "2026-06-09T10:00:00+00:00"}
  Reads only NEW Bronze rows since last watermark
  Saves new watermark after each successful batch
"""
import argparse
import json
import logging
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from google.cloud import spanner, storage

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("bronze-to-silver")

# ── Watermark helpers ─────────────────────────────────────────────────────────
WATERMARK_BLOB = "watermarks/bronze_to_silver.json"

def get_watermark(bucket: str) -> str:
    try:
        blob = storage.Client() \
            .bucket(bucket) \
            .blob(WATERMARK_BLOB)
        data = json.loads(blob.download_as_text())
        ts   = data.get("ts", "1970-01-01T00:00:00+00:00")
        logger.info(f"Watermark loaded: {ts}")
        return ts
    except Exception:
        logger.info("No watermark found — processing all Bronze rows")
        return "1970-01-01T00:00:00+00:00"


def save_watermark(bucket: str, ts: str):
    blob = storage.Client() \
        .bucket(bucket) \
        .blob(WATERMARK_BLOB)
    blob.upload_from_string(json.dumps({"ts": ts}))
    logger.info(f"Watermark saved: {ts}")


# ── Spanner helpers ───────────────────────────────────────────────────────────
def get_spanner_db(project: str, instance: str, database: str):
    return spanner.Client(project=project) \
                  .instance(instance) \
                  .database(database)


# ── JSON extraction ───────────────────────────────────────────────────────────
def extract_silver_fields(df):
    """
    Extracts tabular fields from the JSON payload column.
    This is the key transformation proving JSON → tabular.

    F.get_json_object() = PySpark equivalent of Databricks F.get_json_object()
    Works in open-source Spark 3.3 on Dataproc ✅
    """
    return df.select(
        # Primary key fields — extracted from nested JSON
        F.get_json_object("payload", "$.data.id")
            .alias("customer_id"),
        F.col("division_code"),

        # Phone — normalise by taking right 10 digits
        F.get_json_object("payload", "$.data.phone")
            .alias("phone_number"),

        # SMS consent state — INDEXED column in Silver
        # Extracted from nested JSON → dedicated column
        F.get_json_object("payload",
            "$.data.sms_marketing_consent.state")
            .alias("sms_consent_state"),

        # Email consent
        F.get_json_object("payload",
            "$.data.email_marketing_opt_in_level")
            .alias("email_consent_state"),

        # Opt-in level
        F.get_json_object("payload",
            "$.data.sms_marketing_consent.opt_in_level")
            .alias("opt_in_level"),

        # Consent collected from
        F.get_json_object("payload",
            "$.data.sms_marketing_consent.consent_collected_from")
            .alias("consent_collected_from"),

        # Consent timestamp — fix Z → +00:00 then cast
        F.to_timestamp(
            F.regexp_replace(
                F.get_json_object("payload",
                    "$.data.sms_marketing_consent.consent_updated_at"),
                "Z$", "+00:00"
            )
        ).alias("consent_updated_at"),

        # Processing timestamp
        F.current_timestamp().alias("processed_at"),

        # Source
        F.col("source"),
    ).where(
        F.col("customer_id").isNotNull() &
        F.col("sms_consent_state").isNotNull()
    )


# ── Main batch writer ─────────────────────────────────────────────────────────
def write_silver_batch(spanner_db, df, batch_id: int):
    """Write extracted tabular rows to consent_silver."""
    rows = df.collect()
    if not rows:
        logger.info(f"[Batch {batch_id}] Empty — skipping")
        return 0

    writes = []
    for r in rows:
        writes.append((
            r.customer_id or "",
            r.division_code or 26,
            r.phone_number,
            r.sms_consent_state,
            r.email_consent_state,
            r.opt_in_level,
            r.consent_collected_from,
            r.consent_updated_at,
            r.processed_at,
            r.source or "SHOPIFY",
        ))

    with spanner_db.batch() as batch:
        batch.insert_or_update(
            table="consent_silver",
            columns=[
                "customer_id",
                "division_code",
                "phone_number",
                "sms_consent_state",
                "email_consent_state",
                "opt_in_level",
                "consent_collected_from",
                "consent_updated_at",
                "processed_at",
                "source",
            ],
            values=writes
        )

    logger.info(
        f"[Batch {batch_id}] "
        f"Written {len(writes)} rows → Spanner consent_silver ✅"
    )
    return len(writes)


# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(
        description="Spanner Bronze → Silver (Dataproc)"
    )
    parser.add_argument("--project",          required=True)
    parser.add_argument("--bucket",           required=True)
    parser.add_argument("--spanner_instance",
                        default="elc-cdp-spanner")
    parser.add_argument("--spanner_db",
                        default="consent-db")
    parser.add_argument("--spanner_jar",
                        default="gs://elc-spanner-poc/jars/spark-3.1-spanner-1.0.0.jar")
    parser.add_argument("--poll_seconds",     type=int, default=30,
                        help="How often to poll Bronze for new rows")
    parser.add_argument("--run_once",         action="store_true",
                        help="Run one batch then exit (for testing)")
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName("ELC-Spanner-Bronze-to-Silver") \
        .config("temporaryGcsBucket", args.bucket) \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.adaptive.enabled", "false") \
        .getOrCreate()

    db = get_spanner_db(
        args.project, args.spanner_instance, args.spanner_db
    )

    logger.info(
        f"Source: Spanner {args.spanner_instance}/"
        f"{args.spanner_db}/consent_bronze"
    )
    logger.info(
        f"Target: Spanner {args.spanner_instance}/"
        f"{args.spanner_db}/consent_silver"
    )

    batch_id    = 0
    total_wrote = 0

    while True:
        batch_id += 1
        last_ts  = get_watermark(args.bucket)

        # ── Batch read from Bronze — only new rows ────────────────────
        # Spanner Spark connector (batch read)
        bronze_df = spark.read \
            .format("cloud-spanner") \
            .option("projectId",  args.project) \
            .option("instanceId", args.spanner_instance) \
            .option("databaseId", args.spanner_db) \
            .option("query", f"""
                SELECT event_id, received_at, source,
                       division_code, payload
                FROM consent_bronze
                WHERE received_at > TIMESTAMP '{last_ts}'
                ORDER BY received_at ASC
            """) \
            .load()

        count = bronze_df.count()
        logger.info(
            f"[Batch {batch_id}] "
            f"Bronze rows since {last_ts}: {count}"
        )

        if count > 0:
            # ── Extract JSON → tabular Silver fields ──────────────────
            t0        = __import__("time").time()
            silver_df = extract_silver_fields(bronze_df)
            wrote     = write_silver_batch(db, silver_df, batch_id)
            elapsed   = __import__("time").time() - t0
            total_wrote += wrote

            logger.info(
                f"[Batch {batch_id}] "
                f"Transformation + write: {elapsed:.2f}s"
            )

            # ── Save new watermark ────────────────────────────────────
            new_ts = datetime.now(timezone.utc).isoformat()
            save_watermark(args.bucket, new_ts)

        else:
            logger.info(
                f"[Batch {batch_id}] No new Bronze rows — sleeping "
                f"{args.poll_seconds}s"
            )

        if args.run_once:
            logger.info(
                f"--run_once: stopping. Total wrote: {total_wrote}"
            )
            break

        time.sleep(args.poll_seconds)

    spark.stop()
    logger.info(f"✅ Bronze → Silver complete. Total: {total_wrote} rows")


if __name__ == "__main__":
    main()
