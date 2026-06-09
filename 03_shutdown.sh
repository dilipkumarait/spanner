#!/bin/bash
# 03_shutdown.sh — Stop all jobs and cluster
PROJECT="poc-for-gcp-497606"
REGION="us-central1"
CLUSTER="elc-spanner-cluster"

echo "=== Killing active jobs ==="
for job in $(gcloud dataproc jobs list \
  --cluster=${CLUSTER} --region=${REGION} \
  --project=${PROJECT} --state-filter=active \
  --format="value(reference.jobId)" 2>/dev/null); do
  gcloud dataproc jobs kill $job \
    --region=${REGION} --project=${PROJECT} --quiet
  echo "  Killed: $job"
done

echo ""
echo "=== Stopping cluster ==="
gcloud dataproc clusters stop ${CLUSTER} \
  --region=${REGION} --project=${PROJECT}

echo ""
echo "✅ All stopped"
echo "Spanner instance still running (~\$0.09/hour for 100 PUs)"
echo "To delete Spanner: gcloud spanner instances delete elc-cdp-spanner --project=${PROJECT}"
