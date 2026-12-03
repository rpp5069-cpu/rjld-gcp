"""
rjld_live_collect.py
--------------------
Weekly collection run for the live RJLD dashboard (GitHub Actions).

Sources
  * USAJobs  – Chaplain series 0060 + religious keywords (rjld_api_collectors)
  * Jooble   – religious keywords (rjld_api_collectors.fetch_jooble)
  * SerpAPI  – Google Jobs, nationwide, capped at SERPAPI_MAX_CALLS per run
               (default 20, which keeps a weekly schedule inside the 100
               searches/month free tier). Keywords rotate week to week.

Every source is optional: a source without credentials is skipped and
recorded as "skipped" in the status file. A source WITH credentials that
returns nothing marks the run incomplete, so the workflow can fail loudly
instead of publishing a silently thin week.

Outputs (in --out, default ./out):
  rjld_YYYYMMDD.json       scored, filtered, deduplicated, enriched postings
  collection_status.json   per-source counts and the incomplete flag

Environment:
  USAJOBS_KEY, USAJOBS_EMAIL, JOOBLE_KEY, SERPAPI_KEY   (all optional)
  JOOBLE_MAX_PAGES   default 20 pages per keyword
  SERPAPI_MAX_CALLS  default 20
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from rjld_api_collectors import (  # noqa: E402
    RELIGIOUS_KEYWORDS,
    collect_all_usajobs,
    deduplicate,
    fetch_jooble,
    score_and_filter,
)
from rjld_onet_utils import backfill_salary_from_raw_record  # noqa: E402
from rjld_live_signals import enrich  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("rjld_live_collect")

# USAJobs gets the Phase 1 keyword list plus the keyword groups used by the
# notebook behind the published finding (USAJobs_Religious_Orgs_DataCollection).
USAJOBS_EXTRA_KEYWORDS = [
    "spiritual care", "pastoral", "religious program", "religious support",
    "faith-based", "bereavement counseling",
]

# SerpAPI rotation pool (from SerpAPI Religious Jobs 30k.ipynb, state sweep list).
SERPAPI_KEYWORDS = [
    "chaplain", "hospital chaplain", "pastor", "ministry", "spiritual care",
    "religious education", "faith-based", "campus ministry", "church administrator",
    "bereavement counselor", "spiritual director", "worship leader",
    "youth minister", "hospice chaplain", "rabbi", "imam", "priest", "deacon",
    "director of religious education", "digital ministry", "online ministry",
    "virtual chaplain", "missionary", "clergy",
]
SERPAPI_URL = "https://serpapi.com/search.json"


# ---------------------------------------------------------------------------
# SerpAPI (Google Jobs)
# ---------------------------------------------------------------------------

def serpapi_keywords_for_week(n: int, today: datetime) -> list[str]:
    """Rotate through SERPAPI_KEYWORDS so each week covers a different slice."""
    week = today.isocalendar()[1]
    start = (week * n) % len(SERPAPI_KEYWORDS)
    return [SERPAPI_KEYWORDS[(start + i) % len(SERPAPI_KEYWORDS)] for i in range(n)]


def _serp_record(job: dict, keyword: str, run_ts: str) -> dict:
    ext = job.get("detected_extensions") or {}
    apply = [o.get("link") for o in job.get("apply_options") or [] if o.get("link")]
    return {
        "title": job.get("title"),
        "organization": job.get("company_name"),
        "department": None,
        "location": job.get("location"),
        "salary_min": None,
        "salary_max": None,
        "salary_raw": ext.get("salary"),
        "open_date": ext.get("posted_at"),
        "close_date": None,
        "url": apply[0] if apply else job.get("share_link"),
        "description_snippet": (job.get("description") or "")[:1000],
        "query_keyword": keyword,
        "query_series": None,
        "source": job.get("via") or "Google Jobs",
        "platform": "google_jobs_serpapi",
        "retrieval_timestamp": run_ts,
    }


def collect_serpapi(api_key: str, run_ts: str, max_calls: int, today: datetime) -> tuple[list[dict], int]:
    """One Google Jobs page per keyword, nationwide. Returns (records, calls used)."""
    records: list[dict] = []
    calls = 0
    for kw in serpapi_keywords_for_week(max_calls, today):
        params = {"engine": "google_jobs", "q": kw, "location": "United States",
                  "hl": "en", "gl": "us", "api_key": api_key}
        try:
            resp = requests.get(SERPAPI_URL, params=params, timeout=60)
            calls += 1
        except requests.RequestException as exc:
            log.warning("SerpAPI request error (%s): %s", kw, exc)
            continue
        if resp.status_code == 429:
            log.warning("SerpAPI quota reached after %d calls.", calls)
            break
        data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
        if resp.status_code != 200 or "error" in data:
            msg = data.get("error", resp.text[:200])
            # "hasn't returned any results" is an empty page, not a failure.
            if "any results" not in str(msg):
                log.warning("SerpAPI HTTP %d (%s): %s", resp.status_code, kw, msg)
            continue
        jobs = data.get("jobs_results") or []
        records.extend(_serp_record(j, kw, run_ts) for j in jobs)
        time.sleep(1)
    log.info("SerpAPI: %d records from %d calls.", len(records), calls)
    return records, calls


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run(out_dir: str) -> dict:
    now = datetime.now(timezone.utc)
    run_ts = now.isoformat()
    os.makedirs(out_dir, exist_ok=True)

    usajobs_key, usajobs_email = os.environ.get("USAJOBS_KEY"), os.environ.get("USAJOBS_EMAIL")
    jooble_key = os.environ.get("JOOBLE_KEY")
    serp_key = os.environ.get("SERPAPI_KEY")
    jooble_pages = int(os.environ.get("JOOBLE_MAX_PAGES", "20"))
    serp_calls = int(os.environ.get("SERPAPI_MAX_CALLS", "20"))

    raw: list[dict] = []
    sources: dict[str, dict] = {}

    if usajobs_key and usajobs_email:
        recs = collect_all_usajobs(usajobs_key, usajobs_email, run_ts,
                                   keywords=RELIGIOUS_KEYWORDS + USAJOBS_EXTRA_KEYWORDS)
        sources["USAJobs"] = {"status": "ok" if recs else "empty", "raw": len(recs)}
        raw += recs
    else:
        sources["USAJobs"] = {"status": "skipped", "raw": 0}

    if jooble_key:
        recs = []
        for kw in RELIGIOUS_KEYWORDS:
            recs += fetch_jooble(jooble_key, run_ts, kw, max_pages=jooble_pages)
            time.sleep(0.3)
        sources["Jooble"] = {"status": "ok" if recs else "empty", "raw": len(recs)}
        raw += recs
    else:
        sources["Jooble"] = {"status": "skipped", "raw": 0}

    if serp_key and serp_calls > 0:
        recs, used = collect_serpapi(serp_key, run_ts, serp_calls, now)
        sources["SerpAPI"] = {"status": "ok" if recs else "empty", "raw": len(recs),
                              "calls": used}
        raw += recs
    else:
        sources["SerpAPI"] = {"status": "skipped", "raw": 0}

    scored = score_and_filter(raw, min_score=0.3,
                              keywords=RELIGIOUS_KEYWORDS + USAJOBS_EXTRA_KEYWORDS)
    final = deduplicate(scored)
    for r in final:
        backfill_salary_from_raw_record(r)
        enrich(r)

    for name, platform in (("USAJobs", "federal_api"), ("Jooble", "commercial_aggregator"),
                           ("SerpAPI", "google_jobs_serpapi")):
        sources[name]["kept"] = sum(1 for r in final if r.get("platform") == platform)

    path = os.path.join(out_dir, f"rjld_{now:%Y%m%d}.json")
    with open(path, "w") as f:
        json.dump(final, f, default=str)

    status = {
        "run_timestamp": run_ts,
        "output_file": os.path.basename(path),
        "raw_records": len(raw),
        "kept_records": len(final),
        "sources": sources,
        "empty_sources": [k for k, v in sources.items() if v["status"] == "empty"],
        "incomplete": any(v["status"] == "empty" for v in sources.values())
                      or all(v["status"] == "skipped" for v in sources.values()),
    }
    with open(os.path.join(out_dir, "collection_status.json"), "w") as f:
        json.dump(status, f, indent=2)
    log.info("Wrote %s (%d postings).", path, len(final))
    return status


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out")
    run(ap.parse_args().out)
