"""
rjld_multilabel_predict.py
------------------------------
Aim 2, step 3: score every posting in job_postings_enriched with the
fine-tuned multi-label transformer and write per-label probabilities +
thresholded booleans to job_postings_labeled. Runs as a Vertex AI Batch
Prediction job or a Cloud Run Job (packaged via Dockerfile.scoring) — not
interactively.

Usage:
    python rjld_multilabel_predict.py \\
        --project=YOUR_PROJECT_ID --bq_dataset=rjld \\
        --model_gcs_dir=gs://YOUR_BUCKET/rjld/models/run_2026_07_25 \\
        --model_version=run_2026_07_25 --threshold=0.5
"""

import os
import logging
import argparse
import tempfile
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from rjld_labels import THEMATIC_LABELS, DEFAULT_LABEL_THRESHOLD

logger = logging.getLogger(__name__)


def _download_model(model_gcs_dir: str) -> str:
    if not model_gcs_dir.startswith("gs://"):
        return model_gcs_dir  # already local, e.g. for testing
    from google.cloud import storage
    bucket_name, _, prefix = model_gcs_dir[5:].partition("/")
    client = storage.Client()
    local_dir = tempfile.mkdtemp(prefix="rjld_model_")
    blobs = list(client.list_blobs(bucket_name, prefix=prefix))
    if not blobs:
        raise RuntimeError(f"No model artifacts found at {model_gcs_dir}")
    for blob in blobs:
        rel_path = blob.name[len(prefix):].lstrip("/")
        local_path = os.path.join(local_dir, rel_path)
        blob.download_to_filename(local_path)
    logger.info("Downloaded model from %s to %s", model_gcs_dir, local_dir)
    return local_dir


def score_dataframe(df: pd.DataFrame, model_dir: str, threshold: float,
                     batch_size: int = 32) -> pd.DataFrame:
    import torch
    from transformers import AutoTokenizer, AutoModelForSequenceClassification

    tokenizer = AutoTokenizer.from_pretrained(model_dir)
    model = AutoModelForSequenceClassification.from_pretrained(model_dir)
    model.eval()

    texts = (df["title"].fillna("") + " " + df["description_snippet"].fillna("")).tolist()
    all_probs = []
    with torch.no_grad():
        for i in range(0, len(texts), batch_size):
            batch = texts[i:i + batch_size]
            enc = tokenizer(batch, truncation=True, padding=True, max_length=256, return_tensors="pt")
            logits = model(**enc).logits
            probs = torch.sigmoid(logits).numpy()
            all_probs.append(probs)
    probs = np.concatenate(all_probs, axis=0) if all_probs else np.zeros((0, len(THEMATIC_LABELS)))

    out = df[["dedup_key"]].copy()
    for i, label in enumerate(THEMATIC_LABELS):
        out[f"{label}_prob"] = probs[:, i]
        out[label] = (probs[:, i] >= threshold)
    return out


def run(args) -> int:
    from google.cloud import bigquery

    client = bigquery.Client(project=args.project)
    query = f"""
        SELECT dedup_key, title, description_snippet
        FROM `{args.project}.{args.bq_dataset}.job_postings_enriched`
    """
    if not args.rescore_all:
        query += f"""
        WHERE dedup_key NOT IN (
            SELECT dedup_key FROM `{args.project}.{args.bq_dataset}.job_postings_labeled`
            WHERE model_version = '{args.model_version}'
        )
        """
    try:
        df = client.query(query).to_dataframe()
    except Exception as exc:
        logger.warning("job_postings_labeled may not exist yet (%s); scoring full corpus.", exc)
        df = client.query(query.split("WHERE dedup_key NOT IN")[0]).to_dataframe()

    if df.empty:
        logger.info("Nothing new to score.")
        return 0

    model_dir = _download_model(args.model_gcs_dir)
    scored = score_dataframe(df, model_dir, threshold=args.threshold)
    scored["model_version"] = args.model_version
    scored["scored_timestamp"] = datetime.now(timezone.utc).isoformat()

    table_ref = f"{args.project}.{args.bq_dataset}.job_postings_labeled"
    job = client.load_table_from_dataframe(
        scored, table_ref,
        job_config=bigquery.LoadJobConfig(write_disposition="WRITE_APPEND", autodetect=True),
    )
    job.result()
    logger.info("Scored and wrote %d rows to %s", len(scored), table_ref)
    return len(scored)


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--project", default=os.environ.get("GCP_PROJECT"))
    p.add_argument("--bq_dataset", default=os.environ.get("BQ_DATASET", "rjld"))
    p.add_argument("--model_gcs_dir", required=True)
    p.add_argument("--model_version", required=True)
    p.add_argument("--threshold", type=float, default=DEFAULT_LABEL_THRESHOLD)
    p.add_argument("--rescore_all", action="store_true",
                    help="Re-score every row rather than only unscored ones (e.g. after a threshold change).")
    return p.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run(parse_args())
