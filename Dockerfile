# ── RJLD Batch Re-enrichment Launcher — Cloud Run Job image ──────────────────
# Thin wrapper so Cloud Scheduler can trigger the Dataflow BATCH pipeline
# (full O*NET re-enrichment / backfill) the same way it already triggers
# rjld-collector: via the Cloud Run Jobs REST API + an OAuth service account.

FROM python:3.11-slim

WORKDIR /app

COPY requirements-pipeline.txt .
RUN pip install --no-cache-dir -r requirements-pipeline.txt

# Install Machine Learning libraries, including Hugging Face Accelerate
RUN pip install --no-cache-dir torch transformers scikit-learn pandas accelerate tensorboard

COPY setup.py .
COPY rjld_labels.py .
COPY rjld_onet_utils.py .
COPY rjld_api_collectors.py .
COPY rjld_pubsub_utils.py .
COPY rjld_dataflow_pipeline.py .
COPY rjld_multilabel_train.py /app/

CMD ["sh", "-c", "python rjld_dataflow_pipeline.py --mode=batch --runner=DataflowRunner --project=$GCP_PROJECT --region=$GCP_REGION --bq_dataset=$BQ_DATASET --temp_location=gs://$GCS_BUCKET/dataflow/temp --staging_location=gs://$GCS_BUCKET/dataflow/staging --setup_file=/app/setup.py --service_account_email=rjld-sa@rjld-gcp.iam.gserviceaccount.com"]
