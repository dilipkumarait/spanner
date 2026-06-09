#!/bin/bash
# =============================================================================
# 00_setup.sh — ELC Spanner Streaming POC — Full Infrastructure Setup
# =============================================================================
# Creates:
#   - GCS bucket (checkpoints + JARs)
#   - Pub/Sub topic + subscription
#   - Cloud Spanner instance + database + tables (bronze + silver)
#   - Dataproc cluster
#   - Downloads Spanner Spark connector JAR
# =============================================================================
set -e

# ── CONFIG ────────────────────────────────────────────────────────────────────
PROJECT="poc-for-gcp-497606"
REGION="us-central1"
ZONE="us-central1-a"
CLUSTER="elc-spanner-cluster"
BUCKET="elc-spanner-poc"

# Pub/Sub
TOPIC="elc-cdp-consent-events"
SUBSCRIPTION="elc-cdp-consent-sub"

# Spanner
SPANNER_INSTANCE="elc-cdp-spanner"
SPANNER_DB="consent-db"

echo "================================================================="
echo "ELC Spanner Streaming POC — Setup"
echo "Project: ${PROJECT} | Region: ${REGION}"
echo "================================================================="

# =============================================================================
echo ""
echo "=== PHASE 1: Enable APIs ==="
# =============================================================================
gcloud services enable \
  dataproc.googleapis.com \
  pubsub.googleapis.com \
  spanner.googleapis.com \
  storage.googleapis.com \
  bigquery.googleapis.com \
  bigqueryconnection.googleapis.com \
  --project=${PROJECT}
echo "✅ APIs enabled"

# =============================================================================
echo ""
echo "=== PHASE 2: Create GCS Bucket ==="
# =============================================================================
if gcloud storage buckets describe gs://${BUCKET} \
    --project=${PROJECT} &>/dev/null; then
  echo "⏭️  Bucket already exists: gs://${BUCKET}"
else
  gcloud storage buckets create gs://${BUCKET} \
    --location=${REGION} \
    --project=${PROJECT}
  echo "✅ Bucket created: gs://${BUCKET}"
fi

# Create folder structure
for path in "checkpoints/pubsub_to_bronze" "checkpoints/bronze_to_silver" "jars" "scripts" "watermarks"; do
  gcloud storage cp /dev/null "gs://${BUCKET}/${path}/.keep" 2>/dev/null || true
  echo "  ✅ gs://${BUCKET}/${path}"
done

# =============================================================================
echo ""
echo "=== PHASE 3: Create Pub/Sub Topic + Subscription ==="
# =============================================================================
if gcloud pubsub topics describe ${TOPIC} \
    --project=${PROJECT} &>/dev/null; then
  echo "⏭️  Topic already exists: ${TOPIC}"
else
  gcloud pubsub topics create ${TOPIC} \
    --project=${PROJECT}
  echo "✅ Topic created: ${TOPIC}"
fi

if gcloud pubsub subscriptions describe ${SUBSCRIPTION} \
    --project=${PROJECT} &>/dev/null; then
  echo "⏭️  Subscription already exists: ${SUBSCRIPTION}"
else
  gcloud pubsub subscriptions create ${SUBSCRIPTION} \
    --topic=${TOPIC} \
    --ack-deadline=60 \
    --message-retention-duration=7d \
    --project=${PROJECT}
  echo "✅ Subscription created: ${SUBSCRIPTION}"
fi

# =============================================================================
echo ""
echo "=== PHASE 4: Download Spanner Spark Connector JAR ==="
# =============================================================================
cd /tmp
JAR_NAME="spark-3.1-spanner-1.0.0.jar"
if [ ! -f "${JAR_NAME}" ]; then
  echo "Downloading Spanner Spark connector..."
  wget -q --show-progress \
    "https://repo1.maven.org/maven2/com/google/cloud/spark/spark-3.1-spanner/1.0.0/spark-3.1-spanner-1.0.0.jar"
fi

gcloud storage cp /tmp/${JAR_NAME} \
  gs://${BUCKET}/jars/${JAR_NAME}
echo "✅ Spanner JAR uploaded: gs://${BUCKET}/jars/${JAR_NAME}"

# =============================================================================
echo ""
echo "=== PHASE 5: Create Cloud Spanner Instance ==="
# =============================================================================
SPANNER_STATE=$(gcloud spanner instances describe ${SPANNER_INSTANCE} \
  --project=${PROJECT} \
  --format="value(state)" 2>/dev/null || echo "NOT_FOUND")

if [ "${SPANNER_STATE}" = "NOT_FOUND" ]; then
  echo "Creating Spanner instance ${SPANNER_INSTANCE}..."
  gcloud spanner instances create ${SPANNER_INSTANCE} \
    --config=regional-${REGION} \
    --description="ELC CDP Consent Store POC" \
    --processing-units=100 \
    --project=${PROJECT}
  echo "✅ Spanner instance created"
else
  echo "⏭️  Spanner instance already exists: ${SPANNER_INSTANCE} (${SPANNER_STATE})"
fi

# =============================================================================
echo ""
echo "=== PHASE 6: Create Spanner Database ==="
# =============================================================================
DB_EXISTS=$(gcloud spanner databases list \
  --instance=${SPANNER_INSTANCE} \
  --project=${PROJECT} \
  --format="value(name)" 2>/dev/null | grep -c "${SPANNER_DB}" || echo "0")

if [ "${DB_EXISTS}" = "0" ]; then
  gcloud spanner databases create ${SPANNER_DB} \
    --instance=${SPANNER_INSTANCE} \
    --project=${PROJECT}
  echo "✅ Database created: ${SPANNER_DB}"
else
  echo "⏭️  Database already exists: ${SPANNER_DB}"
fi

# =============================================================================
echo ""
echo "=== PHASE 7: Create Spanner Tables ==="
# =============================================================================
echo "Creating consent_bronze and consent_silver tables..."
gcloud spanner databases ddl update ${SPANNER_DB} \
  --instance=${SPANNER_INSTANCE} \
  --project=${PROJECT} \
  --ddl="
CREATE TABLE IF NOT EXISTS consent_bronze (
  event_id        STRING(36)  NOT NULL,
  received_at     TIMESTAMP   NOT NULL OPTIONS (allow_commit_timestamp=true),
  source          STRING(50),
  division_code   INT64,
  payload         JSON,
) PRIMARY KEY (event_id);

CREATE TABLE IF NOT EXISTS consent_silver (
  customer_id              STRING(36)  NOT NULL,
  division_code            INT64       NOT NULL,
  phone_number             STRING(25),
  sms_consent_state        STRING(20),
  email_consent_state      STRING(20),
  opt_in_level             STRING(30),
  consent_collected_from   STRING(50),
  consent_updated_at       TIMESTAMP,
  processed_at             TIMESTAMP,
  source                   STRING(50),
) PRIMARY KEY (customer_id, division_code);

CREATE INDEX IF NOT EXISTS idx_silver_sms_consent
  ON consent_silver (sms_consent_state);

CREATE INDEX IF NOT EXISTS idx_silver_division
  ON consent_silver (division_code);
"
echo "✅ Tables created: consent_bronze + consent_silver"

# =============================================================================
echo ""
echo "=== PHASE 8: Create Dataproc Cluster ==="
# =============================================================================
CLUSTER_STATE=$(gcloud dataproc clusters describe ${CLUSTER} \
  --region=${REGION} --project=${PROJECT} \
  --format="value(status.state)" 2>/dev/null || echo "NOT_FOUND")

if [ "${CLUSTER_STATE}" = "NOT_FOUND" ]; then
  echo "Creating cluster ${CLUSTER}..."
  gcloud dataproc clusters create ${CLUSTER} \
    --project=${PROJECT} \
    --region=${REGION} \
    --zone=${ZONE} \
    --master-machine-type=n1-standard-4 \
    --master-boot-disk-size=100GB \
    --num-workers=2 \
    --worker-machine-type=n1-standard-4 \
    --worker-boot-disk-size=100GB \
    --image-version=2.1-debian11 \
    --scopes=cloud-platform \
    --bucket=${BUCKET} \
    --max-idle=4h
  echo "✅ Cluster created: ${CLUSTER}"
elif [ "${CLUSTER_STATE}" = "STOPPED" ]; then
  gcloud dataproc clusters start ${CLUSTER} \
    --region=${REGION} --project=${PROJECT}
  echo "✅ Cluster started"
else
  echo "✅ Cluster is ${CLUSTER_STATE}"
fi

# =============================================================================
echo ""
echo "=== PHASE 9: Upload Pipeline Scripts ==="
# =============================================================================
SCRIPT_DIR="$(dirname "$0")"
gcloud storage cp \
  ${SCRIPT_DIR}/01_simulate_events.py \
  ${SCRIPT_DIR}/02_pubsub_to_bronze.py \
  ${SCRIPT_DIR}/03_bronze_to_silver.py \
  ${SCRIPT_DIR}/04_validate.py \
  gs://${BUCKET}/scripts/
echo "✅ Scripts uploaded"

# =============================================================================
echo ""
echo "================================================================="
echo "✅ SETUP COMPLETE"
echo "================================================================="
echo ""
echo "Config:"
echo "  Bucket:          gs://${BUCKET}"
echo "  Pub/Sub topic:   ${TOPIC}"
echo "  Subscription:    ${SUBSCRIPTION}"
echo "  Spanner:         ${SPANNER_INSTANCE}/${SPANNER_DB}"
echo "  Cluster:         ${CLUSTER}"
echo "  JAR:             gs://${BUCKET}/jars/spark-3.1-spanner-1.0.0.jar"
echo ""
echo "Next: ./01_run_pipeline.sh"
