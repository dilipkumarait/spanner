"""
03_bronze_to_silver.py
=======================
Dataproc Job 2 — Spanner Bronze → Spanner Silver

FIXED: Uses Python Spanner client directly.
No Spark connector JAR needed — same pattern as Job 1.

What it does:
  Reads consent_bronze using watermark-based incremental loop
  For each batch:
    - Reads only NEW Bronze rows since last watermark
    - Extracts fields from JSON payload using json.loads + dict.get
    - Writes tabular rows to consent_silver (indexed, fast lookup)

This proves the JSON caveat from our 1-pager:
  Bronze = JSON blob (slow, not indexable)
  Silver = tabular columns (indexed, <5ms key lookup)
"""
import argparse
import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone

from google.cloud import spanner, storage

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("bronze-to-silver")

running = True

def handle_stop(sig, frame):
    global running
    logger.info("Stop signal — shutting down cleanly")
    running = False

signal.signal(signal.SIGINT,  handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


# ── Watermark helpers ──────────────────────────────────────────────────────────
WATERMARK_BLOB = "watermarks/bronze_to_silver.json"

def get_watermark(bucket: str) -> str:
    try:
        blob = storage.Client() \
            .bucket(bucket) \
            .blob(WATERMARK_BLOB)
        data = json.loads(blob.download_as_text())
        ts   = data.get("ts", "1970-01-01T00:00:00Z")
        logger.info(f"Watermark loaded: {ts}")
        return ts
    except Exception:
        logger.info("No watermark found — processing all Bronze rows")
        return "1970-01-01T00:00:00Z"


def save_watermark(bucket: str, ts: str):
    blob = storage.Client() \
        .bucket(bucket) \
        .blob(WATERMARK_BLOB)
    blob.upload_from_string(json.dumps({"ts": ts}))
    logger.info(f"Watermark saved: {ts}")


# ── JSON extraction ────────────────────────────────────────────────────────────
def extract_silver_row(payload_str: str, division_code: int):
    """
    Extract tabular fields from raw JSON payload.
    This is the key transformation proving JSON → tabular.
    """
    try:
        payload = json.loads(payload_str)
        data    = payload.get("data", {})
        consent = data.get("sms_marketing_consent", {})

        customer_id = str(data.get("id", "")).strip()
        if not customer_id:
            return None

        # Parse consent timestamp
        ts_raw = consent.get("consent_updated_at", "")
        if ts_raw:
            ts_raw = ts_raw.replace("Z", "+00:00")
            try:
                consent_ts = datetime.fromisoformat(ts_raw)
            except Exception:
                consent_ts = datetime.now(timezone.utc)
        else:
            consent_ts = datetime.now(timezone.utc)

        return {
            "customer_id":            customer_id,
            "division_code":          int(division_code),
            "phone_number":           str(data.get("phone", "") or ""),
            "sms_consent_state":      str(consent.get("state", "") or ""),
            "email_consent_state":    str(data.get(
                "email_marketing_opt_in_level", "") or ""),
            "opt_in_level":           str(consent.get(
                "opt_in_level", "") or ""),
            "consent_collected_from": str(consent.get(
                "consent_collected_from", "") or ""),
            "consent_updated_at":     consent_ts,
            "processed_at":           datetime.now(timezone.utc),
            "source":                 str(
                payload.get("metadata", {}).get("source", "SHOPIFY")
            ),
        }
    except Exception as e:
        logger.error(f"JSON extraction error: {e}")
        return None


# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(
        description="Spanner Bronze → Silver"
    )
    parser.add_argument("--project",          required=True)
    parser.add_argument("--bucket",           default="elc-spanner-poc")
    parser.add_argument("--spanner_instance", default="elc-cdp-spanner")
    parser.add_argument("--spanner_db",       default="consent-db")
    parser.add_argument("--poll_seconds",     type=int, default=30)
    parser.add_argument("--batch_size",       type=int, default=200)
    parser.add_argument("--run_once",         action="store_true")
    args = parser.parse_args()

    db = spanner.Client(project=args.project) \
                .instance(args.spanner_instance) \
                .database(args.spanner_db)

    logger.info(
        f"Source: {args.spanner_instance}/{args.spanner_db}/consent_bronze"
    )
    logger.info(
        f"Target: {args.spanner_instance}/{args.spanner_db}/consent_silver"
    )

    batch_id    = 0
    total_wrote = 0

    while running:
        batch_id += 1
        last_ts   = get_watermark(args.bucket)

        # ── Read new Bronze rows since last watermark ──────────────────
        with db.snapshot() as snapshot:
            results = snapshot.execute_sql(
                f"""SELECT event_id, received_at, division_code, payload
                    FROM consent_bronze
                    WHERE received_at > TIMESTAMP '{last_ts}'
                    ORDER BY received_at ASC
                    LIMIT {args.batch_size}"""
            )
            bronze_rows = list(results)

        logger.info(
            f"[Batch {batch_id}] "
            f"Bronze rows since {last_ts}: {len(bronze_rows)}"
        )

        if bronze_rows:
            # ── Extract JSON → tabular Silver fields ───────────────────
            silver_writes = []
            max_ts        = None

            for event_id, received_at, division_code, payload_str in bronze_rows:
                row = extract_silver_row(payload_str, division_code)
                if row:
                    silver_writes.append((
                        row["customer_id"],
                        row["division_code"],
                        row["phone_number"],
                        row["sms_consent_state"],
                        row["email_consent_state"],
                        row["opt_in_level"],
                        row["consent_collected_from"],
                        row["consent_updated_at"],
                        row["processed_at"],
                        row["source"],
                    ))
                    max_ts = received_at

            # ── Write Silver rows ──────────────────────────────────────
            if silver_writes:
                t0 = time.perf_counter()
                with db.batch() as batch:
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
                        values=silver_writes
                    )
                elapsed = (time.perf_counter() - t0) * 1000
                total_wrote += len(silver_writes)

                logger.info(
                    f"[Batch {batch_id}] "
                    f"Written {len(silver_writes)} rows → "
                    f"consent_silver ✅ in {elapsed:.0f}ms"
                )

                # ── Save new watermark ─────────────────────────────────
                if max_ts:
                    save_watermark(
                        args.bucket,
                        max_ts.isoformat()
                    )

        else:
            logger.info(
                f"[Batch {batch_id}] "
                f"No new Bronze rows — sleeping {args.poll_seconds}s"
            )

        if args.run_once:
            logger.info(
                f"--run_once: done. Total wrote: {total_wrote}"
            )
            break

        time.sleep(args.poll_seconds)

    logger.info(
        f"✅ Bronze → Silver complete. Total: {total_wrote} rows"
    )


if __name__ == "__main__":
    main()
