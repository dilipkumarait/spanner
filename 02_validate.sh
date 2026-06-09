#!/bin/bash
# =============================================================================
# 02_validate.sh — Run full validation
# =============================================================================
set -e

PROJECT="poc-for-gcp-497606"
REGION="us-central1"
CLUSTER="elc-spanner-cluster"
BUCKET="elc-spanner-poc"
SPANNER_JAR="gs://${BUCKET}/jars/spark-3.1-spanner-1.0.0.jar"
SPARK_PROPS="spark.executor.memory=3g,spark.driver.memory=3g,spark.executor.cores=1,spark.sql.shuffle.partitions=4,spark.sql.adaptive.enabled=false"

echo "================================================================="
echo "ELC Spanner POC — Validation"
echo "================================================================="

# Quick Spanner counts via gcloud
echo ""
echo "=== Quick check: Spanner row counts ==="
gcloud spanner databases execute-sql consent-db \
  --instance=elc-cdp-spanner \
  --project=${PROJECT} \
  --sql="SELECT 'bronze' as tbl, COUNT(*) as cnt FROM consent_bronze
        UNION ALL
        SELECT 'silver', COUNT(*) FROM consent_silver"

echo ""
echo "=== Consent state distribution ==="
gcloud spanner databases execute-sql consent-db \
  --instance=elc-cdp-spanner \
  --project=${PROJECT} \
  --sql="SELECT sms_consent_state, COUNT(*) as cnt
        FROM consent_silver
        GROUP BY 1 ORDER BY 2 DESC"

echo ""
echo "=== Submit full validation job ==="
gcloud dataproc jobs submit pyspark \
  gs://${BUCKET}/scripts/04_validate.py \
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
  --latency_samples=20
