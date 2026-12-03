"""
rjld_live_build.py
------------------
Merges every collection run into the cumulative dataset the live dashboard
reads, and recomputes the state-level income correlation.

Inputs
  --previous   postings.json from the last deploy (gh-pages), if any
  --run        this week's rjld_YYYYMMDD.json (optional; omit to rebuild only)
  --status     this week's collection_status.json (optional)
  --meta-prev  meta.json from the last deploy, if any
  --context    context_state.json (ACS + IRS, by state)

Outputs (in --out, default data/)
  postings.json   one row per unique posting (dedup_key), with first/last seen
  meta.json       run history, source counts, live and published correlations

The July 2026 Colab export (seed/rjld_seed_20260714.csv.gz, 4,192 postings)
is always merged in as the baseline, so the longitudinal record starts there
rather than at the first automated run.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
from datetime import datetime, timezone

import pandas as pd
from scipy.stats import pearsonr

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
from rjld_live_signals import enrich  # noqa: E402

SEED_CSV = os.path.join(ROOT, "seed", "rjld_seed_20260714.csv.gz")
PUBLISHED = os.path.join(ROOT, "seed", "published_finding.json")

FIELDS = ["id", "title", "org", "location", "state", "source", "platform",
          "salary_min", "salary_max", "url", "snippet", "digital_count",
          "traditional_count", "digital_ratio", "typology", "labels", "keyword",
          "first_seen", "last_seen", "times_seen"]
SNIPPET_CHARS = 280

ECON_VARS = ["median_hh_income", "poverty_rate", "broadband_rate", "orgs_per_100k"]
SIGNAL_VARS = ["avg_digital_ratio", "pct_digital_forward", "pct_has_virtual"]


def _clean(v):
    if v is None:
        return None
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    return v


def to_row(rec: dict, seen: str) -> dict:
    """Compact dashboard row from an enriched collector record."""
    def money(v):
        v = _clean(pd.to_numeric(v, errors="coerce")) if v is not None else None
        return round(float(v)) if v is not None else None
    return {
        "id": rec["dedup_key"],
        "title": rec.get("title") or "",
        "org": _clean(rec.get("organization")) or "",
        "location": _clean(rec.get("location")) or "",
        "state": rec.get("state"),
        "source": _clean(rec.get("source")) or "",
        "platform": rec.get("platform") or "",
        "salary_min": money(rec.get("salary_min")),
        "salary_max": money(rec.get("salary_max")),
        "url": _clean(rec.get("url")) or "",
        "snippet": (_clean(rec.get("description_snippet")) or "")[:SNIPPET_CHARS],
        "digital_count": rec.get("digital_count", 0),
        "traditional_count": rec.get("traditional_count", 0),
        "digital_ratio": rec.get("digital_ratio", 0.0),
        "typology": rec.get("typology"),
        "labels": rec.get("labels", []),
        "keyword": _clean(rec.get("query_keyword")) or "",
        "first_seen": seen,
        "last_seen": seen,
        "times_seen": 1,
    }


def load_rows(path: str | None) -> dict[str, dict]:
    if not path or not os.path.exists(path):
        return {}
    with open(path) as f:
        d = json.load(f)
    return {r[0]: dict(zip(d["fields"], r)) for r in d["rows"]}


def seed_rows() -> list[dict]:
    df = pd.read_csv(SEED_CSV)
    out = []
    for rec in df.to_dict("records"):
        rec = {k: _clean(v) for k, v in rec.items()}
        enrich(rec)
        out.append(to_row(rec, str(rec["retrieval_timestamp"])[:10]))
    return out


def merge(rows: dict[str, dict], new: list[dict]) -> int:
    """Upsert; returns how many ids were new."""
    added = 0
    for r in new:
        cur = rows.get(r["id"])
        if cur is None:
            rows[r["id"]] = r
            added += 1
            continue
        if r["last_seen"] > cur["last_seen"]:
            keep_first, n = cur["first_seen"], cur["times_seen"] + 1
            cur.update(r)
            cur["first_seen"], cur["times_seen"] = keep_first, n
        elif r["first_seen"] < cur["first_seen"]:
            cur["first_seen"] = r["first_seen"]
    return added


def state_table(rows: list[dict], ctx: dict) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    df = df[df["state"].notna()]
    if df.empty:
        return pd.DataFrame()
    g = df.groupby("state").agg(
        postings=("id", "count"),
        avg_digital_ratio=("digital_ratio", "mean"),
        pct_digital_forward=("typology", lambda x: (x == "DIGITAL_FORWARD").mean() * 100),
        pct_has_virtual=("digital_count", lambda x: (x > 0).mean() * 100),
    )
    c = pd.DataFrame.from_dict(ctx.get("states", {}), orient="index")
    return g.join(c[[v for v in ECON_VARS if v in c.columns]], how="left")


def correlations(table: pd.DataFrame) -> dict:
    out = {}
    for s in SIGNAL_VARS:
        for e in ECON_VARS:
            if table.empty or e not in table:
                continue
            v = table[[s, e]].dropna()
            if len(v) > 3 and v[s].nunique() > 1 and v[e].nunique() > 1:
                r, p = pearsonr(v[s], v[e])
                out[f"{s}|{e}"] = {"r": round(float(r), 4), "p": round(float(p), 4),
                                   "n_states": int(len(v))}
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--previous")
    ap.add_argument("--meta-prev")
    ap.add_argument("--run")
    ap.add_argument("--status")
    ap.add_argument("--context", required=True)
    ap.add_argument("--out", default="data")
    a = ap.parse_args()

    with open(a.context) as f:
        ctx = json.load(f)
    meta_prev = {}
    if a.meta_prev and os.path.exists(a.meta_prev):
        with open(a.meta_prev) as f:
            meta_prev = json.load(f)

    rows = load_rows(a.previous)
    runs = meta_prev.get("runs", [])

    seed_added = merge(rows, seed_rows())
    if not any(r.get("kind") == "baseline" for r in runs):
        runs.insert(0, {"date": "2026-07-14", "kind": "baseline", "kept": 4192,
                        "new": seed_added,
                        "note": "Colab export (USAJobs + Jooble), July 9-14, 2026"})

    if a.run:
        with open(a.run) as f:
            recs = json.load(f)
        status = {}
        if a.status and os.path.exists(a.status):
            with open(a.status) as f:
                status = json.load(f)
        run_date = (status.get("run_timestamp") or datetime.now(timezone.utc).isoformat())[:10]
        merge(rows, [to_row(r, run_date) for r in recs])
        # Counted after merging so a re-run of the same day reports the same number.
        new = sum(1 for r in rows.values() if r["first_seen"] == run_date)
        runs = [r for r in runs if not (r.get("kind") == "weekly" and r["date"] == run_date)]
        runs.append({"date": run_date, "kind": "weekly", "kept": len(recs), "new": new,
                     "sources": status.get("sources", {}),
                     "incomplete": status.get("incomplete", False)})

    all_rows = sorted(rows.values(), key=lambda r: (r["last_seen"], r["id"]), reverse=True)
    latest = max((r["last_seen"] for r in all_rows), default=None)

    table_all = state_table(all_rows, ctx)
    table_usaj = state_table([r for r in all_rows if r["platform"] == "federal_api"], ctx)
    with open(PUBLISHED) as f:
        published = json.load(f)

    meta = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "latest_run": latest,
        "total_postings": len(all_rows),
        "active_postings": sum(1 for r in all_rows if r["last_seen"] == latest),
        "runs": runs,
        "context": {k: ctx.get(k) for k in ("acs_year", "acs_note", "irs_retrieved")},
        "published_finding": published,
        "live_correlations": {"all_sources": correlations(table_all),
                              "usajobs_only": correlations(table_usaj)},
    }

    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, "postings.json"), "w") as f:
        json.dump({"fields": FIELDS, "rows": [[r.get(k) for k in FIELDS] for r in all_rows]},
                  f, separators=(",", ":"), default=str)
    with open(os.path.join(a.out, "meta.json"), "w") as f:
        json.dump(meta, f, indent=1, default=str)
    with open(os.path.join(a.out, "context_state.json"), "w") as f:
        json.dump(ctx, f, indent=1)
    key = "avg_digital_ratio|median_hh_income"
    live = meta["live_correlations"]["all_sources"].get(key)
    print(f"{len(all_rows)} postings ({meta['active_postings']} in latest run {latest}); "
          f"live r(digital ratio, income) = {live}")


if __name__ == "__main__":
    main()
