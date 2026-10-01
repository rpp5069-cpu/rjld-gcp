"""
rjld_cooccurrence.py
------------------------
Aim 2, step 4: quantify how the four thematic labels co-occur across scored
postings. For every label pair, computes:

  - n_cooccur : postings tagged with BOTH labels
  - jaccard   : n_cooccur / |A ∪ B| — how often the two travel together as
                a fraction of postings carrying either
  - pmi       : log( P(A,B) / (P(A) * P(B)) ) — how much MORE (or less)
                often the pair co-occurs than chance given each label's
                individual frequency. This is what actually surfaces
                *unexpectedly* strong hybrid-role pairings (e.g.
                spiritual_care + digital_facilitation) rather than pairings
                that look strong merely because both labels are common.

Writes the pairwise table to label_cooccurrence, and additionally exports a
node/edge JSON (networkx graph, edges weighted by PMI) to GCS for the
dashboard's network panel.

Usage:
    python rjld_cooccurrence.py --project=YOUR_PROJECT_ID --bq_dataset=rjld \\
        --model_version=run_2026_07_25 --bucket=YOUR_GCS_BUCKET
"""

import os
import json
import math
import logging
import argparse
import itertools
from datetime import datetime, timezone

import pandas as pd

from rjld_labels import THEMATIC_LABELS

logger = logging.getLogger(__name__)


def compute_cooccurrence(df: pd.DataFrame) -> pd.DataFrame:
    n_total = len(df)
    rows = []
    freq = {label: df[label].sum() for label in THEMATIC_LABELS}

    for label_a, label_b in itertools.combinations(THEMATIC_LABELS, 2):
        n_a, n_b = freq[label_a], freq[label_b]
        both = ((df[label_a]) & (df[label_b])).sum()
        either = ((df[label_a]) | (df[label_b])).sum()
        jaccard = both / either if either else 0.0

        p_a, p_b, p_ab = n_a / n_total, n_b / n_total, both / n_total
        pmi = math.log(p_ab / (p_a * p_b)) if p_ab > 0 and p_a > 0 and p_b > 0 else float("-inf")

        rows.append({
            "label_a": label_a, "label_b": label_b,
            "n_cooccur": int(both), "n_a": int(n_a), "n_b": int(n_b),
            "jaccard": round(float(jaccard), 4),
            "pmi": round(pmi, 4) if pmi != float("-inf") else None,
        })

    result = pd.DataFrame(rows)
    result["computed_timestamp"] = datetime.now(timezone.utc).isoformat()
    return result


def build_network_json(cooc_df: pd.DataFrame, freq: dict[str, int]) -> dict:
    """Node/edge JSON for the dashboard's network panel (no networkx dependency needed for this shape)."""
    nodes = [{"id": label, "frequency": int(freq.get(label, 0))} for label in THEMATIC_LABELS]
    edges = [
        {"source": row["label_a"], "target": row["label_b"],
         "weight": row["pmi"], "jaccard": row["jaccard"], "n_cooccur": row["n_cooccur"]}
        for _, row in cooc_df.iterrows() if row["pmi"] is not None
    ]
    return {"nodes": nodes, "edges": edges, "generated_at": datetime.now(timezone.utc).isoformat()}


def run(args) -> None:
    from google.cloud import bigquery, storage

    client = bigquery.Client(project=args.project)
    query = f"""
        SELECT dedup_key, {', '.join(THEMATIC_LABELS)}
        FROM `{args.project}.{args.bq_dataset}.job_postings_labeled`
        WHERE model_version = '{args.model_version}'
    """
    df = client.query(query).to_dataframe()
    if df.empty:
        raise RuntimeError(f"No rows for model_version={args.model_version} in job_postings_labeled.")
    for label in THEMATIC_LABELS:
        df[label] = df[label].astype(bool)

    cooc_df = compute_cooccurrence(df)
    table_ref = f"{args.project}.{args.bq_dataset}.label_cooccurrence"
    job = client.load_table_from_dataframe(
        cooc_df, table_ref,
        job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE", autodetect=True),
    )
    job.result()
    logger.info("Wrote %d label-pair rows to %s", len(cooc_df), table_ref)

    freq = {label: int(df[label].sum()) for label in THEMATIC_LABELS}
    network_json = build_network_json(cooc_df, freq)

    bucket = args.bucket or os.environ["GCS_BUCKET"]
    blob_name = "rjld/network/label_network.json"
    storage.Client(project=args.project).bucket(bucket).blob(blob_name).upload_from_string(
        json.dumps(network_json, indent=2), content_type="application/json"
    )
    logger.info("Wrote network JSON to gs://%s/%s", bucket, blob_name)


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--project", default=os.environ.get("GCP_PROJECT"))
    p.add_argument("--bq_dataset", default=os.environ.get("BQ_DATASET", "rjld"))
    p.add_argument("--model_version", required=True)
    p.add_argument("--bucket", default=os.environ.get("GCS_BUCKET"))
    return p.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run(parse_args())
