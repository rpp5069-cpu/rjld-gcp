#!/usr/bin/env bash
# rjld_gcp_setup.sh  (v4.1 — batch + streaming + MLOps)
# ─────────────────────────────────────────────────────────────────────────────
# One-time GCP environment bootstrap for the RJLD pipeline.
# Run with: bash rjld_gcp_setup.sh
#
# New in v4 (on top of the v3 bucket/dataset/service-account/secrets setup):
#   • Pub/Sub topic + dead-letter topic + pull subscription for the
#     Dataflow streaming pipeline
#   • Artifact Registry repo for the four container images
#   • Additional APIs: pubsub, dataflow, aiplatform, artifactregistry
#   • Additional IAM roles on rjld-sa: pubsub.publisher/subscriber,
#     dataflow.worker, aiplatform.user, artifactregistry.writer
#
# FIX in v4.1: grants roles/iam.serviceAccountUser (actAs) on rjld-sa to
# rjld-sa itself and to the current gcloud user. rjld_dataflow_pipeline.py
# launches every Dataflow job with service_account_email=rjld-sa, and GCP
# requires the caller to hold actAs on that target — even when the caller
# IS rjld-sa (e.g. the rjld-batch-reenrich Cloud Run Job, which runs as
# rjld-sa, submitting a Dataflow job that also runs as rjld-sa). Without
# this grant, both rjld-batch-reenrich and any manual streaming-pipeline
# launch fail with "Current user cannot act as service account rjld-sa@...".
#
# Prerequisites:
#   • gcloud CLI installed and authenticated (gcloud auth login)
#   • Billing enabled on the project
#   • The environment variables below set in your shell or .env file
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

# ── Configuration — edit these before running ─────────────────────────────
PROJECT_ID="${GCP_PROJECT:-rjld-gcp}"
REGION="${GCP_REGION:-us-east1}"
GCS_BUCKET="${GCS_BUCKET:-${PROJECT_ID}-rjld}"
BQ_DATASET="${BQ_DATASET:-rjld}"
SA_NAME="rjld-sa"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
PUBSUB_TOPIC="${PUBSUB_TOPIC:-rjld-postings-raw}"
PUBSUB_DLQ_TOPIC="${PUBSUB_TOPIC}-dlq"
PUBSUB_SUB="${PUBSUB_TOPIC}-sub"
ARTIFACT_REPO="rjld-images"
# ─────────────────────────────────────────────────────────────────────────────

echo "=== RJLD GCP Setup (v4) ==="
echo "Project    : ${PROJECT_ID}"
echo "Region     : ${REGION}"
echo "Bucket     : ${GCS_BUCKET}"
echo "BQ dataset : ${BQ_DATASET}"
echo "Pub/Sub    : ${PUBSUB_TOPIC} (+ ${PUBSUB_DLQ_TOPIC}, ${PUBSUB_SUB})"
echo ""

gcloud config set project "${PROJECT_ID}"

# 1. Enable APIs
echo ">> Enabling APIs..."
gcloud services enable \
    bigquery.googleapis.com \
    storage.googleapis.com \
    secretmanager.googleapis.com \
    run.googleapis.com \
    cloudscheduler.googleapis.com \
    cloudbuild.googleapis.com \
    pubsub.googleapis.com \
    dataflow.googleapis.com \
    aiplatform.googleapis.com \
    artifactregistry.googleapis.com \
    --project="${PROJECT_ID}"

# 2. GCS bucket
echo ">> Creating GCS bucket gs://${GCS_BUCKET} ..."
if ! gcloud storage buckets describe "gs://${GCS_BUCKET}" --project="${PROJECT_ID}" &>/dev/null; then
    gcloud storage buckets create "gs://${GCS_BUCKET}" \
        --project="${PROJECT_ID}" --location="${REGION}" --uniform-bucket-level-access
    echo "   Created."
else
    echo "   Already exists, skipping."
fi

# 3. BigQuery dataset
echo ">> Creating BigQuery dataset ${BQ_DATASET} ..."
if ! bq --project_id="${PROJECT_ID}" show --dataset "${BQ_DATASET}" &>/dev/null; then
    bq --project_id="${PROJECT_ID}" mk --dataset --location="${REGION}" "${PROJECT_ID}:${BQ_DATASET}"
    echo "   Created."
else
    echo "   Already exists, skipping."
fi

# 4. Service account
echo ">> Creating service account ${SA_EMAIL} ..."
if ! gcloud iam service-accounts describe "${SA_EMAIL}" --project="${PROJECT_ID}" &>/dev/null; then
    gcloud iam service-accounts create "${SA_NAME}" \
        --display-name="RJLD Pipeline Service Account" --project="${PROJECT_ID}"
    echo "   Created."
else
    echo "   Already exists, skipping."
fi

echo ">> Granting IAM roles to ${SA_EMAIL} ..."
for ROLE in \
    roles/bigquery.dataEditor \
    roles/bigquery.jobUser \
    roles/storage.objectAdmin \
    roles/secretmanager.secretAccessor \
    roles/run.invoker \
    roles/pubsub.publisher \
    roles/pubsub.subscriber \
    roles/dataflow.worker \
    roles/dataflow.admin \
    roles/aiplatform.user \
    roles/artifactregistry.writer; do
    gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
        --member="serviceAccount:${SA_EMAIL}" \
        --role="${ROLE}" \
        --condition=None \
        --quiet
done

# rjld_dataflow_pipeline.py launches every Dataflow job with
# service_account_email=rjld-sa — so whoever/whatever CALLS the Dataflow
# CreateJob API (the rjld-batch-reenrich Cloud Run Job, which itself runs as
# rjld-sa, and anyone launching the streaming job by hand from a terminal)
# needs iam.serviceAccounts.actAs on rjld-sa. This is never implicit, even
# when the caller and the target service account are the same one — GCP
# requires an explicit grant either way. Missing this produces:
#   "Current user cannot act as service account rjld-sa@... "
echo ">> Granting roles/iam.serviceAccountUser (actAs) on ${SA_EMAIL} ..."
gcloud iam service-accounts add-iam-policy-binding "${SA_EMAIL}" \
    --member="serviceAccount:${SA_EMAIL}" \
    --role="roles/iam.serviceAccountUser" \
    --project="${PROJECT_ID}" \
    --quiet

CURRENT_USER="$(gcloud config get-value account 2>/dev/null)"
if [[ -n "${CURRENT_USER}" && "${CURRENT_USER}" != "(unset)" ]]; then
    echo ">> Granting roles/iam.serviceAccountUser (actAs) on ${SA_EMAIL} to ${CURRENT_USER} (for manual Dataflow launches) ..."
    gcloud iam service-accounts add-iam-policy-binding "${SA_EMAIL}" \
        --member="user:${CURRENT_USER}" \
        --role="roles/iam.serviceAccountUser" \
        --project="${PROJECT_ID}" \
        --quiet
else
    echo "   Could not detect the current gcloud account — skipping. If you (or"
    echo "   anyone else) will launch the streaming Dataflow job by hand rather"
    echo "   than through rjld-batch-reenrich, grant yourself roles/iam.serviceAccountUser"
    echo "   on ${SA_EMAIL} manually, or run this script again once 'gcloud config get-value account' resolves."
fi

# 5. Secret Manager secrets (empty shells — populate values manually)
echo ">> Creating Secret Manager secrets..."
for SECRET in USAJOBS_KEY USAJOBS_EMAIL JOOBLE_KEY; do
    if ! gcloud secrets describe "${SECRET}" --project="${PROJECT_ID}" &>/dev/null; then
        gcloud secrets create "${SECRET}" --project="${PROJECT_ID}" --replication-policy="automatic"
        echo "   Created secret: ${SECRET}"
    else
        echo "   Secret ${SECRET} already exists, skipping."
    fi
done

# 6. Pub/Sub: main topic + dead-letter topic + pull subscription (Dataflow streaming)
echo ">> Creating Pub/Sub topic ${PUBSUB_TOPIC} ..."
gcloud pubsub topics create "${PUBSUB_TOPIC}" --project="${PROJECT_ID}" 2>/dev/null \
    && echo "   Created." || echo "   Already exists, skipping."

echo ">> Creating Pub/Sub dead-letter topic ${PUBSUB_DLQ_TOPIC} ..."
gcloud pubsub topics create "${PUBSUB_DLQ_TOPIC}" --project="${PROJECT_ID}" 2>/dev/null \
    && echo "   Created." || echo "   Already exists, skipping."

echo ">> Creating Pub/Sub pull subscription ${PUBSUB_SUB} (consumed by the Dataflow streaming job) ..."
gcloud pubsub subscriptions create "${PUBSUB_SUB}" \
    --topic="${PUBSUB_TOPIC}" \
    --project="${PROJECT_ID}" \
    --dead-letter-topic="${PUBSUB_DLQ_TOPIC}" \
    --max-delivery-attempts=5 \
    --ack-deadline=60 \
    2>/dev/null && echo "   Created." || echo "   Already exists, skipping."

# Let Pub/Sub's own service agent publish to the dead-letter topic and lease/ack
# on the subscription, as required for dead-letter delivery to function.
PUBSUB_SA="service-$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')@gcp-sa-pubsub.iam.gserviceaccount.com"
gcloud pubsub topics add-iam-policy-binding "${PUBSUB_DLQ_TOPIC}" \
    --member="serviceAccount:${PUBSUB_SA}" --role="roles/pubsub.publisher" --quiet
gcloud pubsub subscriptions add-iam-policy-binding "${PUBSUB_SUB}" \
    --member="serviceAccount:${PUBSUB_SA}" --role="roles/pubsub.subscriber" --quiet

# 7. Artifact Registry repo for the four container images
echo ">> Creating Artifact Registry repo ${ARTIFACT_REPO} ..."
if ! gcloud artifacts repositories describe "${ARTIFACT_REPO}" --location="${REGION}" --project="${PROJECT_ID}" &>/dev/null; then
    gcloud artifacts repositories create "${ARTIFACT_REPO}" \
        --repository-format=docker --location="${REGION}" --project="${PROJECT_ID}" \
        --description="RJLD collector / dashboard / training / scoring images"
    echo "   Created."
else
    echo "   Already exists, skipping."
fi

echo ""
echo "=== Setup complete. Next steps: ==="
echo ""
echo "1. Populate the three secrets:"
echo "     echo -n 'YOUR_USAJOBS_API_KEY' | gcloud secrets versions add USAJOBS_KEY   --data-file=-"
echo "     echo -n 'YOUR_USAJOBS_EMAIL'   | gcloud secrets versions add USAJOBS_EMAIL --data-file=-"
echo "     echo -n 'YOUR_JOOBLE_API_KEY'  | gcloud secrets versions add JOOBLE_KEY    --data-file=-"
echo ""
echo "2. Build and push all four images:"
echo "     gcloud builds submit --config cloudbuild.yaml \\"
echo "       --substitutions=_PROJECT_ID=${PROJECT_ID},_REGION=${REGION}"
echo ""
echo "3. Deploy the batch collector Cloud Run Job + weekly schedule — see ARCHITECTURE.md §5.3"
echo "4. Launch the streaming Dataflow pipeline (always-on) — see ARCHITECTURE.md §5.4"
echo "5. Schedule nightly batch re-enrichment — see ARCHITECTURE.md §5.5"
echo "6. Submit the Aim 2 Vertex AI Pipeline — see ARCHITECTURE.md §5.6"
echo ""
echo "Do NOT commit a service-account key file for ${SA_EMAIL}. Every job above"
echo "runs under this service account's attached identity (ADC) — no key.json needed."
