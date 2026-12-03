"""
rjld_replicate_published.py
---------------------------
Re-runs the published state-level correlation (r = -0.402, p = 0.038) from
the saved May 28, 2026 USAJobs export, then repeats it under other rules
for postings that list several duty stations.

Usage: python live/rjld_replicate_published.py --context data/context_state.json
(ACS 2022 median household income is what the published figure used; the
baseline context in seed/ is ACS 2022.)
"""
import argparse
import json
import os
import sys

import pandas as pd
from scipy.stats import pearsonr

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from rjld_live_signals import FIPS_TO_ABBR, _NAME_RE, _NAME_TO_ABBR  # noqa: E402

DATA = os.path.join(os.path.dirname(HERE), "seed", "usajobs_spiritual_20260528_1850.csv.gz")


def listed_states(loc):
    return list(dict.fromkeys(_NAME_TO_ABBR[m.group(1)] for m in _NAME_RE.finditer(str(loc).lower())))


def corr(pairs, income):
    s = pd.DataFrame(pairs, columns=["st", "ratio", "w"]).dropna()
    g = s.groupby("st").apply(lambda x: (x.ratio * x.w).sum() / x.w.sum()).to_frame("ratio")
    g["inc"] = g.index.map(income)
    g = g.dropna()
    r, p = pearsonr(g.ratio, g.inc)
    return len(g), r, p


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--context", default=os.path.join(os.path.dirname(HERE), "seed",
                                                      "context_state_baseline.json"))
    ctx = json.load(open(ap.parse_args().context))
    income = {k: v["median_hh_income"] for k, v in ctx["states"].items()}
    d = pd.read_csv(DATA)
    d["listed"] = d.locations_raw.map(listed_states)
    nb_state = d.state_fips.map(lambda x: FIPS_TO_ABBR.get(str(int(x)).zfill(2)) if pd.notna(x) else None)
    rules = {
        "As published (notebook lookup)": [(s, r, 1) for s, r in zip(nb_state, d.digital_ratio)],
        "Single-location postings only": [(a[0], r, 1) for a, r, c in
                                          zip(d.listed, d.digital_ratio, d.location_count) if a and c == 1],
        "Multi-location split evenly": [(s, r, 1 / len(a)) for a, r in zip(d.listed, d.digital_ratio) for s in a],
        "First state listed": [(a[0] if a else None, r, 1) for a, r in zip(d.listed, d.digital_ratio)],
        "Counted in every listed state": [(s, r, 1) for a, r in zip(d.listed, d.digital_ratio) for s in a],
    }
    print(f"{len(d)} postings, ACS {ctx.get('acs_year')}")
    for name, pairs in rules.items():
        n, r, p = corr(pairs, income)
        print(f"  {name:34s} states={n:2d}  r={r:+.3f}  p={p:.3f}")


if __name__ == "__main__":
    main()
