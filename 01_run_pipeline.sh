#!/bin/bash
# =============================================================================
# 01_run_pipeline.sh — Submit all Dataproc jobs
# =============================================================================
set -e

PROJECT="poc-for-gcp-497606"
REGION="us-central1"
CLUSTER="elc-spanner-cluster"
BUCKET="elc-spanner-poc"

SPANNER_JAR="gs://${BUCKET}/jars/spark-3.1-spanner-1.0.0.jar"
SPARK_PROPS="spark.executor.memory=3g,spark.driver.memory=3g,spark.executor.cores=1,spark.sql.shuffle.partitions=4,spark.sql.adaptive.enabled=false"

echo "================================================================="
echo "ELC Spanner POC — Pipeline Execution"
echo "================================================================="

# =============================================================================
echo ""
echo "=== STEP 1: Publish 50 test events to Pub/Sub ==="
# =============================================================================
# Run locally — no Dataproc needed for event generation
pip install google-cloud-pubsub -q 2>/dev/null || true

python3 gs_scripts/01_simulate_events.py \
  --project=${PROJECT} \
  --topic=elc-cdp-consent-events \
  --num_events=50 \
  --interval=0.05 2>/dev/null || \
python3 ~/elc-spanner-poc/01_simulate_events.py \
  --project=${PROJECT} \
  --topic=elc-cdp-consent-events \
  --num_events=50 \
  --interval=0.05

echo "✅ Events published"

# =============================================================================
echo ""
echo "=== STEP 2: Submit Job 1 — Pub/Sub → Spanner Bronze ==="
# =============================================================================
gcloud dataproc jobs submit pyspark \
  gs://${BUCKET}/scripts/02_pubsub_to_bronze.py \
  --cluster=${CLUSTER} \
  --region=${REGION} \
  --project=${PROJECT} \
  --async \
  --jars=${SPANNER_JAR} \
  --properties="${SPARK_PROPS}" \
  -- \
  --project=${PROJECT} \
  --bucket=${BUCKET} \
  --subscription=elc-cdp-consent-sub \
  --spanner_instance=elc-cdp-spanner \
  --spanner_db=consent-db \
  --checkpoint_path=gs://${BUCKET}/checkpoints/pubsub_to_bronze \
  --trigger_seconds=10

echo "✅ Job 1 submitted (Pub/Sub → Bronze)"

# =============================================================================
echo ""
echo "=== STEP 3: Wait 30s for Bronze to fill ==="
# =============================================================================
echo "Waiting 30 seconds for Job 1 to process messages..."
sleep 30

# =============================================================================
echo ""
echo "=== STEP 4: Submit Job 2 — Bronze → Silver (run_once) ==="
# =============================================================================
gcloud dataproc jobs submit pyspark \
  gs://${BUCKET}/scripts/03_bronze_to_silver.py \
  --cluster=${CLUSTER} \
  --region=${REGION} \
  --project=${PROJECT} \
  --jars=${SPANNER_JAR} \
  --properties="${SPARK_PROPS}" \
  -- \
  --project=${PROJECT} \
  --bucket=${BUCKET} \
  --spanner_instance=elc-cdp-spanner \
  --spanner_db=consent-db \
  --run_once

echo "✅ Job 2 complete (Bronze → Silver)"

# =============================================================================
echo ""
echo "=== STEP 5: Verify active jobs ==="
# =============================================================================
gcloud dataproc jobs list \
  --cluster=${CLUSTER} \
  --region=${REGION} \
  --project=${PROJECT} \
  --state-filter=active

echo ""
echo "================================================================="
echo "✅ Pipeline running!"
echo "Run validation: ./02_validate.sh"
echo "================================================================="
