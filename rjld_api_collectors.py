"""
rjld_api_collectors.py  (GCP Edition — v4, Pub/Sub producer)
----------------------------------------------------------------
USAJobs + Jooble collector logic. This module is the BATCH half of the
"batch and streaming pipelines" architecture: it runs on a schedule (Cloud
Run Job, triggered weekly by Cloud Scheduler), does the scoring/filtering/
in-run dedup work exactly as before, and then PUBLISHES each net-new record
to Pub/Sub rather than loading it into BigQuery directly.

Changes from v3:
  • NEW  — publish_records_to_pubsub() replaces write_records_to_bigquery()
    as the primary sink. Each net-new posting becomes one Pub/Sub message on
    PUBSUB_TOPIC ("rjld-postings-raw" by default). The always-on Dataflow
    streaming pipeline (rjld_dataflow_pipeline.py --mode=streaming) consumes
    that topic and lands rows in BigQuery within seconds — decoupling
    collection cadence from ingestion latency.
  • Cross-run dedup still queries BigQuery directly (read-only) via
    fetch_existing_dedup_keys(), since job_postings is the durable system of
    record regardless of which pipeline wrote to it.
  • write_records_to_bigquery() is KEPT (unchanged) as a manual fallback /
    local-testing path — pass write_bq=True, write_pubsub=False to
    run_full_collection() to bypass Pub/Sub entirely, e.g. when Dataflow is
    not running.
  • GCS snapshotting is unchanged: every run still writes the full deduped
    batch to GCS for point-in-time recovery, independent of which sink
    ingests it downstream.

Environment variables expected (set in Cloud Run Job or .env locally):
    GCP_PROJECT      – your GCP project ID
    GCS_BUCKET       – GCS bucket for output artifacts
    BQ_DATASET       – BigQuery dataset name (e.g. "rjld")
    BQ_TABLE         – BigQuery table name   (e.g. "job_postings")
    PUBSUB_TOPIC     – Pub/Sub topic name    (e.g. "rjld-postings-raw")

Secret Manager secret names (must exist in GCP_PROJECT):
    USAJOBS_KEY      – USAJobs API key
    USAJOBS_EMAIL    – USAJobs registered email
    JOOBLE_KEY       – Jooble API key
"""

import os
import re
import time
import json
import hashlib
import logging
import requests
from datetime import datetime, timezone

from rjld_pubsub_utils import publish_records as _publish_records_to_pubsub

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Utility
# ---------------------------------------------------------------------------

def _to_float(v) -> float | None:
    """Safely cast an API salary string (e.g. "45000.00" or None) to float."""
    if v is None:
        return None
    try:
        return float(v)
    except (ValueError, TypeError):
        return None


# ---------------------------------------------------------------------------
# GCP helpers
# ---------------------------------------------------------------------------

def get_secret(secret_id: str, project_id: str | None = None) -> str | None:
    """Retrieve the latest version of a Secret Manager secret, or None."""
    try:
        from google.cloud import secretmanager
        project_id = project_id or os.environ["GCP_PROJECT"]
        client = secretmanager.SecretManagerServiceClient()
        name = f"projects/{project_id}/secrets/{secret_id}/versions/latest"
        response = client.access_secret_version(request={"name": name})
        return response.payload.data.decode("utf-8").strip()
    except Exception as exc:
        logger.warning("Could not load secret '%s': %s", secret_id, exc)
        return None


def fetch_existing_dedup_keys(
    project_id: str | None = None,
    dataset:    str | None = None,
    table:      str | None = None,
) -> set[str]:
    """
    Query BigQuery for every dedup_key already stored in job_postings.
    job_postings is populated by the streaming Dataflow pipeline (or, in
    local-testing mode, by write_records_to_bigquery() below) — either way
    it remains the single source of truth this function reads against.
    """
    try:
        from google.cloud import bigquery
        project_id = project_id or os.environ.get("GCP_PROJECT")
        dataset    = dataset    or os.environ.get("BQ_DATASET", "rjld")
        table      = table      or os.environ.get("BQ_TABLE",   "job_postings")

        client = bigquery.Client(project=project_id)
        query  = (
            f"SELECT DISTINCT dedup_key "
            f"FROM `{project_id}.{dataset}.{table}` "
            f"WHERE dedup_key IS NOT NULL"
        )
        rows = client.query(query).result()
        keys = {row.dedup_key for row in rows}
        logger.info(
            "Fetched %d existing dedup_keys from BigQuery table %s.%s.",
            len(keys), dataset, table,
        )
        return keys
    except Exception as exc:
        logger.warning(
            "Could not fetch existing dedup_keys (table may not exist yet): %s", exc
        )
        return set()


def publish_records_to_pubsub(
    records:    list[dict],
    project_id: str | None = None,
    topic:      str | None = None,
) -> int:
    """
    Publish net-new records to Pub/Sub, one message per posting. This is the
    primary sink in v4 — see module docstring.
    """
    return _publish_records_to_pubsub(records, project_id=project_id, topic=topic)


def write_records_to_bigquery(
    records:    list[dict],
    project_id: str | None = None,
    dataset:    str | None = None,
    table:      str | None = None,
) -> int:
    """
    Manual-fallback / local-testing sink: append `records` directly to
    BigQuery via WRITE_APPEND. Not used by default in v4 — the streaming
    Dataflow pipeline is the normal ingestion path. Kept for parity with v3
    so the collector still works end-to-end if Pub/Sub or Dataflow are
    unavailable (e.g. a laptop dry-run with no streaming job deployed).
    """
    if not records:
        return 0
    try:
        from google.cloud import bigquery
        import pandas as pd

        project_id = project_id or os.environ["GCP_PROJECT"]
        dataset    = dataset    or os.environ.get("BQ_DATASET", "rjld")
        table      = table      or os.environ.get("BQ_TABLE",   "job_postings")

        client    = bigquery.Client(project=project_id)
        table_ref = f"{project_id}.{dataset}.{table}"

        df = pd.DataFrame(records)
        df['salary_min'] = pd.to_numeric(df['salary_min'], errors='coerce')
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            autodetect=True,
        )
        job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
        job.result()
        logger.info("Wrote %d rows to BigQuery table %s", len(records), table_ref)
        return len(records)
    except Exception as exc:
        logger.error("BigQuery write failed: %s", exc)
        return 0


def upload_to_gcs(
    data:       str | bytes,
    blob_name:  str,
    bucket:     str | None = None,
    project_id: str | None = None,
) -> str | None:
    """Upload `data` to GCS and return the gs:// URI, or None on failure."""
    try:
        from google.cloud import storage
        project_id = project_id or os.environ.get("GCP_PROJECT")
        bucket     = bucket     or os.environ["GCS_BUCKET"]
        client = storage.Client(project=project_id)
        blob   = client.bucket(bucket).blob(blob_name)
        if isinstance(data, str):
            data = data.encode("utf-8")
        blob.upload_from_string(data, content_type="application/json")
        uri = f"gs://{bucket}/{blob_name}"
        logger.info("Uploaded snapshot to %s", uri)
        return uri
    except Exception as exc:
        logger.error("GCS upload failed: %s", exc)
        return None


# ---------------------------------------------------------------------------
# Domain definitions (unchanged from Phase 1)
# ---------------------------------------------------------------------------

USAJOBS_BASE_URL = "https://data.usajobs.gov/api/search"
JOOBLE_BASE_URL  = "https://jooble.org/api/{key}"

USAJOBS_OCCUPATIONAL_SERIES = [
    "0060",   # Chaplain
]

RELIGIOUS_KEYWORDS = [
    "chaplain", "pastor", "youth pastor", "associate pastor",
    "minister of music", "minister of education", "clergy", "rabbi",
    "imam", "priest", "deacon", "director of religious education",
    "worship leader", "church administrator", "missionary", "campus minister",
]

EXCLUSION_PATTERNS = [
    r"minister of finance", r"minister of foreign affairs",
    r"prime minister", r"minister of health", r"minister of defense",
]
EXCLUSION_REGEX = re.compile("|".join(EXCLUSION_PATTERNS), flags=re.IGNORECASE)


# ---------------------------------------------------------------------------
# USAJobs collector
# ---------------------------------------------------------------------------

def usajobs_headers(api_key: str, email: str) -> dict:
    return {
        "Host": "data.usajobs.gov",
        "User-Agent": email,
        "Authorization-Key": api_key,
    }


def fetch_usajobs(
    api_key:             str,
    email:               str,
    run_timestamp:       str,
    keyword:             str | None = None,
    occupational_series: str | None = None,
    results_per_page:    int        = 500,
    max_pages:           int        = 200,
) -> list[dict]:
    """Pull postings from USAJobs by keyword and/or occupational series (Deep Search)."""
    all_results: list[dict] = []
    page = 1

    while page <= max_pages:
        params: dict = {"ResultsPerPage": results_per_page, "Page": page}
        if keyword:
            params["Keyword"] = keyword
        if occupational_series:
            params["JobCategoryCode"] = occupational_series

        try:
            resp = requests.get(
                USAJOBS_BASE_URL,
                headers=usajobs_headers(api_key, email),
                params=params,
                timeout=30,
            )
        except requests.RequestException as exc:
            logger.warning(
                "USAJobs request error (keyword=%s, series=%s, page=%d): %s",
                keyword, occupational_series, page, exc,
            )
            break

        if resp.status_code != 200:
            logger.warning(
                "USAJobs HTTP %d (keyword=%s, series=%s): %s",
                resp.status_code, keyword, occupational_series, resp.text[:200],
            )
            break

        data  = resp.json()
        items = data.get("SearchResult", {}).get("SearchResultItems", [])
        if not items:
            break

        for item in items:
            d     = item.get("MatchedObjectDescriptor", {})
            rem   = d.get("PositionRemuneration") or []
            first = rem[0] if rem else {}

            all_results.append({
                "title":        d.get("PositionTitle"),
                "organization": d.get("OrganizationName"),
                "department":   d.get("DepartmentName"),
                "location":     "; ".join(
                    loc.get("LocationName", "") for loc in d.get("PositionLocation", [])
                ),
                "salary_min":   _to_float(first.get("MinimumRange")),
                "salary_max":   _to_float(first.get("MaximumRange")),
                "open_date":    d.get("PositionStartDate"),
                "close_date":   d.get("PositionEndDate"),
                "url":          d.get("PositionURI"),
                "description_snippet": (
                    d.get("UserArea", {}).get("Details", {}).get("JobSummary", "") or ""
                )[:1000],
                "query_keyword":       keyword,
                "query_series":        occupational_series,
                "source":              "USAJobs",
                "platform":            "federal_api",
                "retrieval_timestamp": run_timestamp,
            })

        if len(items) < results_per_page:
            break
        page += 1
        time.sleep(0.5)

    return all_results


def collect_all_usajobs(
    api_key:             str,
    email:               str,
    run_timestamp:       str,
    occupational_series: list[str] | None = None,
    keywords:            list[str] | None = None,
) -> list[dict]:
    occupational_series = occupational_series or USAJOBS_OCCUPATIONAL_SERIES
    keywords            = keywords            or RELIGIOUS_KEYWORDS

    records: list[dict] = []
    for series in occupational_series:
        logger.info("USAJobs series %s (Deep Search)…", series)
        records.extend(fetch_usajobs(api_key, email, run_timestamp,
                                     occupational_series=series))
    for kw in keywords:
        logger.info("USAJobs keyword '%s' (Deep Search)…", kw)
        records.extend(fetch_usajobs(api_key, email, run_timestamp, keyword=kw))
        time.sleep(0.3)

    logger.info("USAJobs: %d total records collected.", len(records))
    return records


# ---------------------------------------------------------------------------
# Jooble collector
# ---------------------------------------------------------------------------

def fetch_jooble(
    api_key:       str,
    run_timestamp: str,
    keyword:       str,
    location:      str = "United States",
    max_pages:     int = 50,
) -> list[dict]:
    url         = JOOBLE_BASE_URL.format(key=api_key)
    all_results: list[dict] = []

    for page in range(1, max_pages + 1):
        payload = {"keywords": keyword, "location": location, "page": str(page)}
        try:
            resp = requests.post(url, json=payload, timeout=30)
        except requests.RequestException as exc:
            logger.warning(
                "Jooble request error (keyword=%s, page=%d): %s", keyword, page, exc
            )
            break

        if resp.status_code != 200:
            logger.warning(
                "Jooble HTTP %d (keyword=%s, page=%d): %s",
                resp.status_code, keyword, page, resp.text[:200],
            )
            break

        data = resp.json()
        jobs = data.get("jobs", [])
        if not jobs:
            break

        for j in jobs:
            all_results.append({
                "title":        j.get("title"),
                "organization": j.get("company"),
                "department":   None,
                "location":     j.get("location"),
                "salary_min":   None,   # backfilled from salary_raw by rjld_onet_utils
                "salary_max":   None,
                "salary_raw":   j.get("salary"),
                "open_date":    j.get("updated"),
                "close_date":   None,
                "url":          j.get("link"),
                "description_snippet": (j.get("snippet") or "")[:1000],
                "query_keyword":    keyword,
                "query_series":     None,
                "source":           j.get("source", "Jooble"),
                "platform":         "commercial_aggregator",
                "retrieval_timestamp": run_timestamp,
            })

        if len(jobs) < 20:
            break
        time.sleep(0.5)

    return all_results


def collect_all_jooble(
    api_key:       str,
    run_timestamp: str,
    keywords:      list[str] | None = None,
) -> list[dict]:
    keywords = keywords or RELIGIOUS_KEYWORDS
    records: list[dict] = []
    for kw in keywords:
        logger.info("Jooble keyword '%s' (Maximized Search)…", kw)
        records.extend(fetch_jooble(api_key, run_timestamp, kw))
        time.sleep(0.3)
    logger.info("Jooble: %d total records collected.", len(records))
    return records


# ---------------------------------------------------------------------------
# Relevance scoring, contamination filtering, in-run dedup (unchanged)
# ---------------------------------------------------------------------------

def is_contaminated(text: str) -> bool:
    if not text:
        return False
    return bool(EXCLUSION_REGEX.search(text))


def relevance_score(record: dict, keywords: list[str] | None = None) -> float:
    keywords = keywords or RELIGIOUS_KEYWORDS
    text = " ".join(
        str(record.get(f, "") or "") for f in ["title", "description_snippet"]
    ).lower()

    if is_contaminated(text):
        return 0.0

    hits      = sum(1 for kw in keywords if kw.lower() in text)
    title_hit = 1 if any(kw.lower() in (record.get("title") or "").lower()
                         for kw in keywords) else 0
    return round(min(1.0, 0.15 * hits + 0.4 * title_hit), 3)


def score_and_filter(
    records:   list[dict],
    min_score: float           = 0.3,
    keywords:  list[str] | None = None,
) -> list[dict]:
    for r in records:
        r["relevance_score"] = relevance_score(r, keywords=keywords)
    filtered = [r for r in records if r["relevance_score"] >= min_score]
    logger.info(
        "Kept %d of %d records at relevance threshold %.2f.",
        len(filtered), len(records), min_score,
    )
    return filtered


def make_dedup_key(record: dict) -> str:
    basis = (
        f"{(record.get('title') or '').strip().lower()}|"
        f"{(record.get('organization') or '').strip().lower()}|"
        f"{(record.get('location') or '').strip().lower()}"
    )
    return hashlib.md5(basis.encode("utf-8")).hexdigest()


def deduplicate(records: list[dict]) -> list[dict]:
    best: dict[str, dict] = {}
    for r in records:
        key        = make_dedup_key(r)
        r["dedup_key"] = key
        if key not in best or r.get("relevance_score", 0) > best[key].get("relevance_score", 0):
            best[key] = r
    deduped = list(best.values())
    logger.info("Deduplicated %d → %d unique postings.", len(records), len(deduped))
    return deduped


# ---------------------------------------------------------------------------
# One-call entry point
# ---------------------------------------------------------------------------

def run_full_collection(
    usajobs_key:         str | None  = None,
    usajobs_email:       str | None  = None,
    jooble_key:          str | None  = None,
    occupational_series: list[str] | None = None,
    keywords:            list[str] | None = None,
    min_score:           float            = 0.3,
    write_pubsub:        bool             = True,
    write_bq:            bool             = False,
    write_gcs:           bool             = True,
    gcs_prefix:          str              = "rjld/snapshots",
) -> list[dict]:
    """
    Full batch collection pipeline. Default sink is Pub/Sub (write_pubsub=True):
    the always-on Dataflow streaming pipeline is expected to be consuming
    PUBSUB_TOPIC and will land net-new records in BigQuery within seconds.

    Set write_bq=True (and write_pubsub=False, if Dataflow isn't running) to
    fall back to a direct WRITE_APPEND load, matching the v3 behavior.

    Deduplication happens in two layers regardless of sink:
      1. In-run: deduplicate() removes duplicates within this batch.
      2. Cross-run: fetch_existing_dedup_keys() queries BigQuery (the
         downstream system of record, however it got populated) so only
         genuinely new postings are published/written.

    The GCS snapshot always writes the full deduped batch (not just the
    net-new slice) so point-in-time recovery is possible independent of the
    ingestion path.
    """
    run_timestamp = datetime.now(timezone.utc).isoformat()

    usajobs_key   = usajobs_key   or get_secret("USAJOBS_KEY")
    usajobs_email = usajobs_email or get_secret("USAJOBS_EMAIL")
    jooble_key    = jooble_key    or get_secret("JOOBLE_KEY")

    all_records: list[dict] = []

    if usajobs_key and usajobs_email:
        all_records.extend(
            collect_all_usajobs(
                usajobs_key, usajobs_email, run_timestamp,
                occupational_series=occupational_series,
                keywords=keywords,
            )
        )
    else:
        logger.warning("Skipping USAJobs (missing credentials).")

    if jooble_key:
        all_records.extend(
            collect_all_jooble(jooble_key, run_timestamp, keywords=keywords)
        )
    else:
        logger.warning("Skipping Jooble (missing credentials).")

    logger.info("Total raw records before filtering: %d", len(all_records))

    scored = score_and_filter(all_records, min_score=min_score, keywords=keywords)
    final  = deduplicate(scored)

    existing_keys = fetch_existing_dedup_keys()
    new_only = [r for r in final if r.get("dedup_key") not in existing_keys]
    logger.info(
        "Net-new records after BQ dedup check: %d  (skipped %d already stored).",
        len(new_only), len(final) - len(new_only),
    )

    if write_pubsub and new_only:
        publish_records_to_pubsub(new_only)
    elif write_bq and new_only:
        write_records_to_bigquery(new_only)
    elif not new_only:
        logger.info("No new records — nothing to publish/write.")

    if write_gcs:
        date_slug = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")
        blob_name = f"{gcs_prefix}/{date_slug}.json"
        upload_to_gcs(json.dumps(final, default=str), blob_name)

    return final
