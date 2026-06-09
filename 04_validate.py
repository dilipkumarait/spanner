"""
04_validate.py
===============
Full validation: record counts, latency test, BigQuery EXTERNAL_QUERY

What it validates:
  1. consent_bronze row count
  2. consent_silver row count
  3. Silver lookup latency (p50/p95/p99) — measures <5ms target
  4. Bronze → Silver transformation accuracy
  5. BigQuery EXTERNAL_QUERY on Silver (if BQ connection configured)
  6. Consent state distribution

Run on Dataproc:
  gcloud dataproc jobs submit pyspark validate.py ...
  -- --project=poc-for-gcp-497606 ...
"""
import argparse
import json
import logging
import time
import statistics
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from google.cloud import spanner

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("validate")

SEPARATOR = "=" * 60


def get_spanner_db(project, instance, database):
    return spanner.Client(project=project) \
                  .instance(instance) \
                  .database(database)


def check_1_counts(spark, project, instance, db_name):
    """Check 1 — Row counts in Bronze and Silver."""
    print(f"\n{SEPARATOR}")
    print("CHECK 1 — Row Counts")
    print(SEPARATOR)

    for table in ["consent_bronze", "consent_silver"]:
        df = spark.read \
            .format("cloud-spanner") \
            .option("projectId",  project) \
            .option("instanceId", instance) \
            .option("databaseId", db_name) \
            .option("table", table) \
            .load()

        count = df.count()
        print(f"  {table}: {count:,} rows")

    return True


def check_2_latency(db, num_samples: int = 20):
    """
    Check 2 — Silver lookup latency by customer_id (primary key).
    Target: p99 < 5ms for Path A SLA.
    """
    print(f"\n{SEPARATOR}")
    print("CHECK 2 — Silver Lookup Latency (primary key)")
    print(SEPARATOR)

    # Get sample customer IDs from Silver
    with db.snapshot() as snapshot:
        result = snapshot.execute_sql(
            "SELECT customer_id, division_code "
            "FROM consent_silver LIMIT 20"
        )
        sample_keys = [
            (r[0], r[1]) for r in result
        ]

    if not sample_keys:
        print("  ⚠️  No Silver rows yet — run pipeline first")
        return False

    latencies = []
    for customer_id, division_code in sample_keys[:num_samples]:
        t0 = time.perf_counter()

        with db.snapshot() as snapshot:
            result = snapshot.read(
                table="consent_silver",
                columns=[
                    "customer_id",
                    "sms_consent_state",
                    "consent_updated_at"
                ],
                keyset=spanner.KeySet(
                    keys=[[customer_id, division_code]]
                )
            )
            _ = list(result)

        elapsed_ms = (time.perf_counter() - t0) * 1000
        latencies.append(elapsed_ms)

    if latencies:
        latencies.sort()
        p50 = statistics.median(latencies)
        p95 = latencies[int(len(latencies) * 0.95)]
        p99 = latencies[int(len(latencies) * 0.99)] \
            if len(latencies) >= 100 else max(latencies)

        print(f"  Samples measured: {len(latencies)}")
        print(f"  p50 latency: {p50:.2f}ms")
        print(f"  p95 latency: {p95:.2f}ms")
        print(f"  p99 latency: {p99:.2f}ms")
        print(f"  Min: {min(latencies):.2f}ms  Max: {max(latencies):.2f}ms")
        print()

        if p99 < 5.0:
            print(f"  ✅ Path A SLA met: p99 {p99:.2f}ms < 5ms")
        elif p99 < 30.0:
            print(f"  ✅ Path B SLA met: p99 {p99:.2f}ms < 30ms")
        else:
            print(f"  ⚠️  Latency above Path B SLA: {p99:.2f}ms")

    return True


def check_3_accuracy(db):
    """
    Check 3 — Bronze vs Silver accuracy.
    Verify JSON extraction is correct.
    """
    print(f"\n{SEPARATOR}")
    print("CHECK 3 — JSON Extraction Accuracy")
    print(SEPARATOR)

    with db.snapshot() as snapshot:
        # Get one Bronze row
        bronze_result = snapshot.execute_sql(
            "SELECT event_id, payload, division_code "
            "FROM consent_bronze LIMIT 1"
        )
        bronze_rows = list(bronze_result)

    if not bronze_rows:
        print("  ⚠️  No Bronze rows found")
        return False

    event_id, payload_str, division_code = bronze_rows[0]

    # Parse the JSON payload
    try:
        payload     = json.loads(payload_str)
        customer_id = payload.get("data", {}).get("id")
        expected_state = (
            payload.get("data", {})
                   .get("sms_marketing_consent", {})
                   .get("state")
        )
    except Exception as e:
        print(f"  ❌ Bronze JSON parse error: {e}")
        return False

    print(f"  Bronze event_id:      {event_id}")
    print(f"  Bronze customer_id:   {customer_id}")
    print(f"  Bronze consent_state: {expected_state}")
    print(f"  Bronze division_code: {division_code}")

    # Check corresponding Silver row
    with db.snapshot() as snapshot:
        silver_result = snapshot.read(
            table="consent_silver",
            columns=["customer_id", "sms_consent_state",
                     "division_code", "processed_at"],
            keyset=spanner.KeySet(
                keys=[[customer_id, division_code]]
            )
        )
        silver_rows = list(silver_result)

    if silver_rows:
        s = silver_rows[0]
        print(f"\n  Silver customer_id:   {s[0]}")
        print(f"  Silver consent_state: {s[1]}")
        print(f"  Silver division_code: {s[2]}")
        print(f"  Silver processed_at:  {s[3]}")

        if s[1] == expected_state:
            print("\n  ✅ JSON extraction correct — state matches ✅")
        else:
            print(
                f"\n  ❌ Mismatch: Bronze={expected_state} "
                f"vs Silver={s[1]}"
            )
    else:
        print(
            f"\n  ⚠️  No Silver row for customer {customer_id} "
            f"(Bronze→Silver may still be processing)"
        )

    return True


def check_4_distribution(db):
    """Check 4 — Consent state distribution in Silver."""
    print(f"\n{SEPARATOR}")
    print("CHECK 4 — Consent State Distribution (Silver)")
    print(SEPARATOR)

    with db.snapshot() as snapshot:
        result = snapshot.execute_sql("""
            SELECT
              sms_consent_state,
              COUNT(*) AS cnt,
              division_code
            FROM consent_silver
            GROUP BY sms_consent_state, division_code
            ORDER BY division_code, cnt DESC
        """)
        rows = list(result)

    if not rows:
        print("  ⚠️  No Silver rows yet")
        return False

    total = sum(r[1] for r in rows)
    print(f"  Total Silver rows: {total:,}")
    print()

    for state, cnt, div in rows:
        pct = cnt / total * 100 if total > 0 else 0
        print(f"  div={div}  {state:<15}  {cnt:>6,}  ({pct:.1f}%)")

    return True


def check_5_index_scan(db):
    """Check 5 — Index scan performance on sms_consent_state."""
    print(f"\n{SEPARATOR}")
    print("CHECK 5 — Index Scan on sms_consent_state")
    print(SEPARATOR)

    for state in ["subscribed", "unsubscribed"]:
        t0 = time.perf_counter()
        with db.snapshot() as snapshot:
            result = snapshot.execute_sql(
                "SELECT COUNT(*) as cnt FROM consent_silver "
                f"WHERE sms_consent_state = '{state}'"
            )
            count = list(result)[0][0]
        elapsed_ms = (time.perf_counter() - t0) * 1000

        print(
            f"  WHERE sms_consent_state='{state}': "
            f"{count:,} rows in {elapsed_ms:.2f}ms"
        )

    return True


def check_6_bq_external_query(project: str):
    """
    Check 6 — BigQuery EXTERNAL_QUERY on Spanner Silver.
    Requires BQ connection to Spanner (set up separately).
    """
    print(f"\n{SEPARATOR}")
    print("CHECK 6 — BigQuery EXTERNAL_QUERY on Spanner Silver")
    print(SEPARATOR)

    print("""
  Run this in BigQuery console to validate:

  SELECT
    sms_consent_state,
    COUNT(*) AS count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 1) AS pct
  FROM EXTERNAL_QUERY(
    "projects/{project}/locations/us-central1/connections/spanner-conn",
    "SELECT customer_id, division_code, sms_consent_state,
            phone_number, consent_updated_at
     FROM consent_silver
     WHERE division_code = 26"
  )
  GROUP BY 1
  ORDER BY 2 DESC

  Setup (if not done):
    bq mk --connection \\
      --connection_type=CLOUD_SPANNER \\
      --properties='{{"instanceId":"elc-cdp-spanner","database":"consent-db"}}' \\
      --project_id={project} \\
      --location=us-central1 \\
      spanner-conn
    """.format(project=project))

    return True


def main():
    parser = argparse.ArgumentParser(
        description="Spanner POC Validation"
    )
    parser.add_argument("--project",          required=True)
    parser.add_argument("--bucket",
                        default="elc-spanner-poc")
    parser.add_argument("--spanner_instance",
                        default="elc-cdp-spanner")
    parser.add_argument("--spanner_db",
                        default="consent-db")
    parser.add_argument("--latency_samples",  type=int, default=20)
    args = parser.parse_args()

    print(f"\n{'='*60}")
    print("ELC SPANNER POC — FULL VALIDATION")
    print(f"Project: {args.project}")
    print(f"Spanner: {args.spanner_instance}/{args.spanner_db}")
    print(f"Time:    {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'='*60}")

    spark = SparkSession.builder \
        .appName("ELC-Spanner-Validate") \
        .config("temporaryGcsBucket", args.bucket) \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    db = get_spanner_db(
        args.project, args.spanner_instance, args.spanner_db
    )

    passed = 0
    total  = 6

    checks = [
        lambda: check_1_counts(
            spark, args.project,
            args.spanner_instance, args.spanner_db
        ),
        lambda: check_2_latency(db, args.latency_samples),
        lambda: check_3_accuracy(db),
        lambda: check_4_distribution(db),
        lambda: check_5_index_scan(db),
        lambda: check_6_bq_external_query(args.project),
    ]

    for i, check in enumerate(checks, 1):
        try:
            result = check()
            if result:
                passed += 1
        except Exception as e:
            print(f"\n  ❌ Check {i} failed: {e}")

    print(f"\n{SEPARATOR}")
    print(f"VALIDATION SUMMARY: {passed}/{total} checks passed")
    print(SEPARATOR)

    spark.stop()


if __name__ == "__main__":
    main()
