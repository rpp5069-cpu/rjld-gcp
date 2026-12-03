"""
rjld_live_context.py
--------------------
State-level context for the live RJLD dashboard:

  * Census ACS 5-year (same variables as Religious_Skills_Analysis.ipynb,
    Section 7): median household income, poverty rate, broadband rate,
    plus total population for per-capita rates. Uses the newest ACS
    5-year release the API serves (it tries this year minus one, then
    older years).
  * IRS Exempt Organizations Business Master File: count of NTEE "X"
    (religion-related) organizations per state, as in
    Religious_AI_Market_DataSources.ipynb, Section 1.

Run monthly by the workflow (the data changes yearly). If a source can't be
fetched, the previous values for that source are kept, so a bad download
never blanks the dashboard.

Usage: python live/rjld_live_context.py --previous data/context_state.json --out data/context_state.json
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import os
import sys
from datetime import datetime, timezone

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from rjld_live_signals import FIPS_TO_ABBR, STATES  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("rjld_live_context")

ACS_VARS = ["B17001_001E", "B17001_002E", "B28002_001E", "B28002_004E",
            "B19013_001E", "B01001_001E"]
IRS_URLS = [f"https://www.irs.gov/pub/irs-soi/eo{i}.csv" for i in range(1, 5)]
UA = {"User-Agent": "RJLD research pipeline (Penn State D.Eng.; github.com/rpp5069-cpu)"}


def _num(v):
    try:
        x = float(v)
        return None if x < 0 else x  # ACS uses large negatives for "not available"
    except (TypeError, ValueError):
        return None


def fetch_acs(api_key: str | None) -> tuple[int, dict[str, dict]]:
    this_year = datetime.now(timezone.utc).year
    last_err = None
    for year in range(this_year - 1, 2021, -1):
        url = f"https://api.census.gov/data/{year}/acs/acs5"
        params = {"get": ",".join(ACS_VARS + ["NAME"]), "for": "state:*"}
        if api_key:
            params["key"] = api_key
        try:
            r = requests.get(url, params=params, timeout=60)
            if r.status_code != 200:
                last_err = f"{year}: HTTP {r.status_code}"
                continue
            rows = r.json()
        except (requests.RequestException, ValueError) as exc:
            last_err = f"{year}: {exc}"
            continue
        header, out = rows[0], {}
        for row in rows[1:]:
            d = dict(zip(header, row))
            abbr = FIPS_TO_ABBR.get(d["state"])
            if not abbr:
                continue
            pov_den, pov = _num(d["B17001_001E"]), _num(d["B17001_002E"])
            hh, bb = _num(d["B28002_001E"]), _num(d["B28002_004E"])
            out[abbr] = {
                "median_hh_income": _num(d["B19013_001E"]),
                "poverty_rate": round(pov / pov_den * 100, 2) if pov_den and pov is not None else None,
                "broadband_rate": round(bb / hh * 100, 2) if hh and bb is not None else None,
                "population": _num(d["B01001_001E"]),
            }
        log.info("ACS %d 5-year: %d states.", year, len(out))
        return year, out
    raise RuntimeError(f"No ACS 5-year release reachable ({last_err})")


def fetch_irs_religious_orgs() -> dict[str, int]:
    counts: dict[str, int] = {}
    for url in IRS_URLS:
        r = requests.get(url, headers=UA, timeout=300)
        r.raise_for_status()
        reader = csv.DictReader(io.StringIO(r.content.decode("utf-8", errors="replace")))
        for row in reader:
            if (row.get("NTEE_CD") or "").strip().upper().startswith("X"):
                st = (row.get("STATE") or "").strip().upper()
                if st in STATES:
                    counts[st] = counts.get(st, 0) + 1
        log.info("IRS %s read; running total %d religion orgs.", url.rsplit("/", 1)[-1],
                 sum(counts.values()))
    return counts


def build(previous: dict | None, census_key: str | None) -> dict:
    prev_states = (previous or {}).get("states", {})
    ctx = {"generated_at": datetime.now(timezone.utc).isoformat(),
           "acs_year": (previous or {}).get("acs_year"),
           "acs_note": (previous or {}).get("acs_note"),
           "irs_retrieved": (previous or {}).get("irs_retrieved"),
           "states": {}}
    acs, irs = None, None
    try:
        ctx["acs_year"], acs = fetch_acs(census_key)
        ctx["acs_note"] = None
    except Exception as exc:  # keep previous ACS values
        log.warning("ACS fetch failed, keeping previous values: %s", exc)
    try:
        irs = fetch_irs_religious_orgs()
        ctx["irs_retrieved"] = datetime.now(timezone.utc).date().isoformat()
    except Exception as exc:  # keep previous IRS values
        log.warning("IRS BMF fetch failed, keeping previous values: %s", exc)

    for abbr, (name, fips) in STATES.items():
        p = prev_states.get(abbr, {})
        s = {"name": name, "fips": fips}
        a = acs.get(abbr, {}) if acs is not None else p
        for k in ("median_hh_income", "poverty_rate", "broadband_rate", "population"):
            s[k] = a.get(k)
        s["religious_orgs"] = irs.get(abbr, 0) if irs is not None else p.get("religious_orgs")
        pop = s["population"]
        s["orgs_per_100k"] = (round(s["religious_orgs"] / pop * 1e5, 1)
                              if pop and s["religious_orgs"] is not None else None)
        ctx["states"][abbr] = s
    return ctx


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--previous")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    prev = None
    if args.previous and os.path.exists(args.previous):
        with open(args.previous) as f:
            prev = json.load(f)
    ctx = build(prev, os.environ.get("CENSUS_API_KEY"))
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w") as f:
        json.dump(ctx, f, indent=1)
    log.info("Wrote %s", args.out)
