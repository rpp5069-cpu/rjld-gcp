"""
rjld_multilabel_train.py
----------------------------
Aim 2, step 2: fine-tune a transformer (default RoBERTa) for multi-label
classification of the four thematic domains in rjld_labels.THEMATIC_LABELS.
Designed to run as a Vertex AI Custom Training job (packaged via
Dockerfile.training), not interactively.

Each posting can carry any subset of the labels simultaneously — this is a
sigmoid/BCE multi-label head, not a softmax/single-label classifier, because
a posting tagged both spiritual_care and digital_facilitation is exactly the
hybrid-role signal Aim 2 is trying to surface.

Usage (inside the training container, or locally with GPU/CPU):
    python rjld_multilabel_train.py \\
        --project=YOUR_PROJECT_ID --bq_dataset=rjld \\
        --model_name=roberta-base --epochs=4 --batch_size=16 \\
        --output_gcs_dir=gs://YOUR_BUCKET/rjld/models/run_2026_07_25 \\
        --experiment=rjld-aim2-multilabel

Environment variables expected:
    GCP_PROJECT, BQ_DATASET, AIP_MODEL_DIR (set automatically by Vertex AI
    Custom Training; falls back to --output_gcs_dir if unset, e.g. for local
    runs)
"""

import os
import json
import logging
import argparse
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from rjld_labels import THEMATIC_LABELS

logger = logging.getLogger(__name__)


def load_training_data(project_id: str | None = None, dataset: str | None = None) -> pd.DataFrame:
    """Join annotation_gold to job_postings_enriched for description text."""
    from google.cloud import bigquery

    project_id = project_id or os.environ.get("GCP_PROJECT")
    dataset    = dataset    or os.environ.get("BQ_DATASET", "rjld")

    client = bigquery.Client(project=project_id)
    label_cols = ", ".join(f"g.{l}" for l in THEMATIC_LABELS)
    query = f"""
        SELECT g.dedup_key, e.title, e.description_snippet, {label_cols}
        FROM `{project_id}.{dataset}.annotation_gold` g
        JOIN `{project_id}.{dataset}.job_postings_enriched` e
          ON g.dedup_key = e.dedup_key
    """
    df = client.query(query).to_dataframe()
    if df.empty:
        raise RuntimeError(
            "No rows in annotation_gold yet. Run rjld_annotation_export.py's "
            "export_annotation_batch() → human annotation → "
            "compute_inter_annotator_agreement() → merge_into_gold() first."
        )
    return df


def build_dataset(df: pd.DataFrame, tokenizer, max_length: int = 256):
    import torch
    from torch.utils.data import Dataset

    class PostingsDataset(Dataset):
        def __init__(self, frame):
            self.texts = (frame["title"].fillna("") + " " + frame["description_snippet"].fillna("")).tolist()
            self.labels = frame[THEMATIC_LABELS].astype(float).values

        def __len__(self):
            return len(self.texts)

        def __getitem__(self, idx):
            enc = tokenizer(self.texts[idx], truncation=True, padding="max_length",
                             max_length=max_length, return_tensors="pt")
            item = {k: v.squeeze(0) for k, v in enc.items()}
            item["labels"] = torch.tensor(self.labels[idx], dtype=torch.float)
            return item

    return PostingsDataset(df)


def compute_metrics(eval_pred) -> dict:
    from sklearn.metrics import f1_score, hamming_loss, precision_score, recall_score

    logits, labels = eval_pred
    probs = 1 / (1 + np.exp(-logits))
    preds = (probs >= 0.5).astype(int)

    metrics = {
        "f1_micro": f1_score(labels, preds, average="micro", zero_division=0),
        "f1_macro": f1_score(labels, preds, average="macro", zero_division=0),
        "hamming_loss": hamming_loss(labels, preds),
    }
    for i, label in enumerate(THEMATIC_LABELS):
        metrics[f"f1_{label}"] = f1_score(labels[:, i], preds[:, i], zero_division=0)
        metrics[f"precision_{label}"] = precision_score(labels[:, i], preds[:, i], zero_division=0)
        metrics[f"recall_{label}"] = recall_score(labels[:, i], preds[:, i], zero_division=0)
    return metrics


def train(args) -> dict:
    import torch
    from transformers import (
        AutoTokenizer, AutoModelForSequenceClassification,
        TrainingArguments, Trainer,
    )
    from sklearn.model_selection import train_test_split

    df = load_training_data(args.project, args.bq_dataset)
    train_df, temp_df = train_test_split(df, test_size=0.3, random_state=42)
    val_df, test_df = train_test_split(temp_df, test_size=0.5, random_state=42)
    logger.info("Split sizes — train: %d, val: %d, test: %d", len(train_df), len(val_df), len(test_df))

    tokenizer = AutoTokenizer.from_pretrained(args.model_name)
    model = AutoModelForSequenceClassification.from_pretrained(
        args.model_name,
        num_labels=len(THEMATIC_LABELS),
        problem_type="multi_label_classification",
    )

    train_ds = build_dataset(train_df, tokenizer)
    val_ds   = build_dataset(val_df, tokenizer)
    test_ds  = build_dataset(test_df, tokenizer)

    run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    training_args = TrainingArguments(
        output_dir=f"/tmp/rjld_train_{run_id}",
        num_train_epochs=args.epochs,
        per_device_train_batch_size=args.batch_size,
        per_device_eval_batch_size=args.batch_size,
        eval_strategy="epoch",
        save_strategy="epoch",
        load_best_model_at_end=True,
        metric_for_best_model="f1_macro",
        logging_steps=20,
        report_to=["tensorboard"],
    )

    trainer = Trainer(
        model=model, args=training_args,
        train_dataset=train_ds, eval_dataset=val_ds,
        compute_metrics=compute_metrics,
    )

    # Vertex AI Experiments tracking (no-op if not running under Vertex AI /
    # aiplatform isn't installed, so local dry-runs still work).
    experiment_run = None
    try:
        from google.cloud import aiplatform
        aiplatform.init(project=args.project, location=args.region, experiment=args.experiment)
        experiment_run = aiplatform.start_run(run=f"rjld-aim2-{run_id}")
        aiplatform.log_params({
            "model_name": args.model_name, "epochs": args.epochs,
            "batch_size": args.batch_size, "n_train": len(train_df), "n_val": len(val_df),
        })
    except Exception as exc:  # noqa: BLE001
        logger.warning("Vertex AI Experiments tracking unavailable (%s) — continuing without it.", exc)

    trainer.train()
    test_metrics = trainer.evaluate(test_ds)
    logger.info("Test metrics: %s", test_metrics)

    if experiment_run is not None:
        from google.cloud import aiplatform
        aiplatform.log_metrics(test_metrics)
        aiplatform.end_run()

    output_dir = args.output_gcs_dir or os.environ.get("AIP_MODEL_DIR")
    if output_dir:
        _save_to_gcs_or_local(trainer, tokenizer, output_dir, test_metrics, run_id, args.model_name)

    return test_metrics


def _save_to_gcs_or_local(trainer, tokenizer, output_dir: str, metrics: dict,
                           run_id: str, model_name: str) -> None:
    local_dir = f"/tmp/rjld_model_{run_id}"
    trainer.save_model(local_dir)
    tokenizer.save_pretrained(local_dir)
    with open(os.path.join(local_dir, "metrics.json"), "w") as fh:
        json.dump({"run_id": run_id, "base_model": model_name, "labels": THEMATIC_LABELS,
                    **{k: float(v) for k, v in metrics.items()}}, fh, indent=2)

    if output_dir.startswith("gs://"):
        from google.cloud import storage
        bucket_name, _, prefix = output_dir[5:].partition("/")
        client = storage.Client()
        bucket = client.bucket(bucket_name)
        for fname in os.listdir(local_dir):
            bucket.blob(f"{prefix}/{fname}").upload_from_filename(os.path.join(local_dir, fname))
        logger.info("Model artifacts uploaded to %s", output_dir)
    else:
        os.makedirs(output_dir, exist_ok=True)
        for fname in os.listdir(local_dir):
            os.replace(os.path.join(local_dir, fname), os.path.join(output_dir, fname))
        logger.info("Model artifacts written to %s", output_dir)


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--project", default=os.environ.get("GCP_PROJECT"))
    p.add_argument("--region", default=os.environ.get("GCP_REGION", "us-east1"))
    p.add_argument("--bq_dataset", default=os.environ.get("BQ_DATASET", "rjld"))
    p.add_argument("--model_name", default="roberta-base")
    p.add_argument("--epochs", type=int, default=4)
    p.add_argument("--batch_size", type=int, default=16)
    p.add_argument("--output_gcs_dir", default=None)
    p.add_argument("--experiment", default="rjld-aim2-multilabel")
    return p.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    train(parse_args())
