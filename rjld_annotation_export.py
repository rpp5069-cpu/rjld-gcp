"""
rjld_annotation_export.py
----------------------------
Aim 2, step 1: build the gold-standard annotation subset and compute
inter-annotator agreement (IAA) once annotators have completed it.

This module has two entry points:

  export_annotation_batch()   — pull a stratified sample from
                                 job_postings_enriched, write it to GCS as a
                                 CSV with one blank column per label in
                                 rjld_labels.THEMATIC_LABELS. Annotators fill
                                 in 0/1 for each label per row (multi-label,
                                 non-exclusive) in a spreadsheet tool of their
                                 choice and export back to CSV.

  compute_inter_annotator_agreement() — load N annotators' completed CSVs
                                 (same dedup_keys, aligned by row), compute
                                 Cohen's kappa (2 annotators) or Fleiss' kappa
                                 (3+) PER LABEL, write results to
                                 iaa_metrics, and return a pass/fail verdict
                                 against rjld_labels.MIN_ACCEPTABLE_KAPPA.

  merge_into_gold() — once IAA clears the bar, reconcile annotators' labels
                                 (majority vote per label) and append to
                                 annotation_gold.

Environment variables expected:
    GCP_PROJECT, GCS_BUCKET, BQ_DATASET
"""

import os
import logging
from datetime import datetime, timezone

import pandas as pd

from rjld_labels import THEMATIC_LABELS, SEED_KEYWORDS, MIN_ACCEPTABLE_KAPPA, DEFAULT_ANNOTATION_BATCH_SIZE

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 1. Stratified sampling + export
# ---------------------------------------------------------------------------

def _weak_label_row(text: str) -> dict[str, int]:
    """Keyword seed hit, used ONLY to stratify sampling — never as ground truth."""
    text = (text or "").lower()
    return {label: int(any(kw in text for kw in kws))
            for label, kws in SEED_KEYWORDS.items()}


def export_annotation_batch(
    n_per_label:  int = DEFAULT_ANNOTATION_BATCH_SIZE,
    already_annotated_query: str | None = None,
    project_id:   str | None = None,
    dataset:      str | None = None,
    bucket:       str = "rjld-gcp-rjld",
    blob_prefix:  str = "rjld/annotation_batches",
) -> str:
    """
    Build a stratified annotation batch: for each thematic label, sample
    n_per_label postings weakly flagged for that label by SEED_KEYWORDS
    (plus a residual "none of the above" stratum), so rarer themes like
    digital_facilitation are not swamped by more common postings. Excludes
    anything already in annotation_gold. Writes a CSV to GCS with blank
    label columns and returns the gs:// URI.
    """
    from google.cloud import bigquery, storage

    project_id = project_id or os.environ.get("GCP_PROJECT")
    dataset    = dataset    or os.environ.get("BQ_DATASET", "rjld")
    bucket     = bucket     or os.environ.get("GCS_BUCKET", "rjld-gcp-rjld")

    client = bigquery.Client(project=project_id)
    exclude_clause = (
        f"AND dedup_key NOT IN ({already_annotated_query})"
        if already_annotated_query else
        f"AND dedup_key NOT IN (SELECT dedup_key FROM `{project_id}.{dataset}.annotation_gold`)"
    )
    query = f"""
        SELECT dedup_key, title, organization, location, source,
               competency_tier, description_snippet
        FROM `{project_id}.{dataset}.job_postings_enriched`
        WHERE description_snippet IS NOT NULL {exclude_clause}
    """
    try:
        df = client.query(query).to_dataframe()
    except Exception as exc:
        logger.warning("annotation_gold table may not exist yet (%s); sampling from full corpus.", exc)
        df = client.query(query.replace(exclude_clause, "")).to_dataframe()

    if df.empty:
        raise RuntimeError("No unannotated postings available to sample from.")

    weak = df["description_snippet"].apply(_weak_label_row).apply(pd.Series)
    df = pd.concat([df, weak], axis=1)

    strata = []
    for label in THEMATIC_LABELS:
        pool = df[df[label] == 1]
        strata.append(pool.sample(min(n_per_label, len(pool)), random_state=42))
    residual = df[(df[THEMATIC_LABELS].sum(axis=1) == 0)]
    strata.append(residual.sample(min(n_per_label, len(residual)), random_state=42))

    batch = pd.concat(strata).drop_duplicates(subset="dedup_key")
    for label in THEMATIC_LABELS:
        batch[label] = ""  # blank for annotators to fill in

    keep_cols = ["dedup_key", "title", "organization", "location", "source",
                 "description_snippet"] + THEMATIC_LABELS
    batch = batch[keep_cols]

    date_slug = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")
    blob_name = f"{blob_prefix}/rjld_annotation_batch_{date_slug}.csv"
    storage.Client(project=project_id).bucket(bucket).blob(blob_name).upload_from_string(
        batch.to_csv(index=False), content_type="text/csv"
    )
    uri = f"gs://{bucket}/{blob_name}"
    logger.info("Wrote annotation batch (%d rows) to %s", len(batch), uri)
    return uri


# ---------------------------------------------------------------------------
# 2. Inter-annotator agreement
# ---------------------------------------------------------------------------

def _load_annotator_csv(path_or_uri: str) -> pd.DataFrame:
    return pd.read_csv(path_or_uri)


def compute_inter_annotator_agreement(
    annotator_csv_paths: list[str],
    project_id: str | None = None,
    dataset:    str | None = None,
    write_to_bq: bool = True,
) -> pd.DataFrame:
    """
    Load 2+ annotators' completed CSVs (same schema as export_annotation_batch,
    label columns now filled with 0/1), align on dedup_key, and compute
    per-label agreement:
      - 2 annotators → Cohen's kappa (sklearn.metrics.cohen_kappa_score)
      - 3+ annotators → Fleiss' kappa (statsmodels.stats.inter_rater.fleiss_kappa)

    Returns a DataFrame with one row per label (metric_name, n_annotators,
    n_items, value) and, if write_to_bq, appends it to iaa_metrics so
    agreement is auditable per label rather than asserted once for the whole
    dataset.
    """
    frames = [_load_annotator_csv(p).set_index("dedup_key") for p in annotator_csv_paths]
    common_keys = set(frames[0].index)
    for f in frames[1:]:
        common_keys &= set(f.index)
    if not common_keys:
        raise RuntimeError("Annotator files share no common dedup_key rows.")
    frames = [f.loc[sorted(common_keys)] for f in frames]

    n_annotators = len(frames)
    results = []

    if n_annotators == 2:
        from sklearn.metrics import cohen_kappa_score
        for label in THEMATIC_LABELS:
            kappa = cohen_kappa_score(frames[0][label].astype(int), frames[1][label].astype(int))
            results.append({"label": label, "metric_name": "cohen_kappa",
                             "n_annotators": 2, "n_items": len(common_keys), "value": round(kappa, 4)})
    else:
        from statsmodels.stats.inter_rater import fleiss_kappa, aggregate_raters
        for label in THEMATIC_LABELS:
            ratings = pd.concat([f[label].astype(int).rename(i) for i, f in enumerate(frames)], axis=1)
            table, _ = aggregate_raters(ratings.values)
            kappa = fleiss_kappa(table)
            results.append({"label": label, "metric_name": "fleiss_kappa",
                             "n_annotators": n_annotators, "n_items": len(common_keys),
                             "value": round(float(kappa), 4)})

    result_df = pd.DataFrame(results)
    result_df["computed_timestamp"] = datetime.now(timezone.utc).isoformat()

    below_bar = result_df[result_df["value"] < MIN_ACCEPTABLE_KAPPA]
    if not below_bar.empty:
        logger.warning(
            "Labels below MIN_ACCEPTABLE_KAPPA (%.2f): %s — refine the annotation "
            "guidelines for these before merging into annotation_gold.",
            MIN_ACCEPTABLE_KAPPA, below_bar["label"].tolist(),
        )

    if write_to_bq:
        from google.cloud import bigquery
        project_id = project_id or os.environ["GCP_PROJECT"]
        dataset    = dataset    or os.environ.get("BQ_DATASET", "rjld")
        client = bigquery.Client(project=project_id)
        table_ref = f"{project_id}.{dataset}.iaa_metrics"
        job = client.load_table_from_dataframe(
            result_df, table_ref,
            job_config=bigquery.LoadJobConfig(write_disposition="WRITE_APPEND", autodetect=True),
        )
        job.result()
        logger.info("Wrote %d IAA rows to %s", len(result_df), table_ref)

    return result_df


# ---------------------------------------------------------------------------
# 3. Merge reconciled annotations into the gold standard
# ---------------------------------------------------------------------------

def merge_into_gold(
    annotator_csv_paths: list[str],
    project_id: str | None = None,
    dataset:    str | None = None,
) -> int:
    """
    Majority-vote reconcile each label across annotators and append the
    result to annotation_gold. Call only after
    compute_inter_annotator_agreement() shows every label at/above
    MIN_ACCEPTABLE_KAPPA.
    """
    from google.cloud import bigquery

    frames = [_load_annotator_csv(p).set_index("dedup_key") for p in annotator_csv_paths]
    common_keys = sorted(set.intersection(*(set(f.index) for f in frames)))
    gold_rows = []
    for key in common_keys:
        row = {"dedup_key": key, "annotator_id": "majority_vote",
               "annotated_timestamp": datetime.now(timezone.utc).isoformat()}
        for label in THEMATIC_LABELS:
            votes = [int(f.loc[key, label]) for f in frames]
            row[label] = int(sum(votes) > len(votes) / 2)
        gold_rows.append(row)

    gold_df = pd.DataFrame(gold_rows)
    project_id = project_id or os.environ["GCP_PROJECT"]
    dataset    = dataset    or os.environ.get("BQ_DATASET", "rjld")
    client = bigquery.Client(project=project_id)
    table_ref = f"{project_id}.{dataset}.annotation_gold"
    job = client.load_table_from_dataframe(
        gold_df, table_ref,
        job_config=bigquery.LoadJobConfig(write_disposition="WRITE_APPEND", autodetect=True),
    )
    job.result()
    logger.info("Merged %d rows into %s", len(gold_df), table_ref)
    return len(gold_df)
