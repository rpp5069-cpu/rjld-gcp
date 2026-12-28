# Religious Job Listings Dataset (RJLD)

A dataset and pipeline for U.S. religious job postings, with a weekly live dashboard on GitHub Pages.
D.Eng. research, Penn State Great Valley, with Dr. Satish M. Srinivasan.

- **Live dashboard:** https://rpp5069-cpu.github.io/rjld-gcp/

## What's here

| Part | Files | Details |
|---|---|---|
| Weekly live dashboard (GitHub Actions): collects USAJOBS, Jooble and SerpAPI Google Jobs postings on Wednesdays, merges them into the cumulative dataset and republishes the dashboard | `.github/workflows/rjld_weekly.yml`, `live/`, `dashboard/`, `seed/` | `LIVE_DASHBOARD.md` |
| GCP pipeline: Cloud Run collector, Pub/Sub, Dataflow streaming into BigQuery, and a multi-label RoBERTa classifier on Vertex AI Pipelines with an inter-annotator agreement gate | `rjld_*.py`, `Dockerfile*`, `cloudbuild.yaml`, `requirements*.txt` | `ARCHITECTURE.md`, `RJLD GCP DEPLOYMENT GUIDE.md` |
| Tests | `tests/` | `python -m pytest tests` |

API keys (USAJOBS, Jooble, SerpAPI, Census) are kept as repository secrets, and GCP services use attached
service accounts. No key files are committed.

## Status

- The weekly live dashboard runs in GitHub Actions (`.github/workflows/rjld_weekly.yml`). The four most recent workflow runs (Dec 3–23, 2026) succeeded, and each weekly run publishes a release with its collection files.
- This describes scheduled activity. This repository does not document users, adoption or impact.
- Whether the RoBERTa classifier has been fine-tuned is not verified; see the project page below.

## Tests

- `pip install -r requirements-live.txt pytest`, then `python -m pytest tests/test_live.py`: 5 tests. They passed on 2026-12-27 on Python 3.13 (Windows).
- The weekly workflow runs the same tests (the "Offline tests" step) before it collects data.
- The tests need no API keys. Collection needs the keys named above. The GCP pipeline has not been re-run for this documentation.

## Methods and limits

The project page describes the methods, the corrections and the limits: <https://rickeypatel.com/engineering/rjld.html>. In summary, as stated there:

- The original exploratory sample is 72 USAJOBS postings from May 28, 2026. After fixing a location error, its result is r = −0.331, p = 0.085 (27 states and DC), not statistically significant. The earlier r = −0.402, p = 0.038 counted one West Virginia posting as Virginia.
- The larger live dataset (December 23, 2026) gives r = +0.108, p = 0.456 across 49 states and DC. It is not a direct comparison, because it adds other job boards and uses newer income data.
- The classifier is designed with an inter-annotator agreement gate (Cohen's κ ≥ 0.6 per label); RoBERTa fine-tuning is not yet verified.

## Reuse and data

**Posting snippets in public files.** The weekly release files, the published dashboard data (`postings.json` on GitHub Pages) and the files in `seed/` include short posting snippets collected from Jooble (up to about 300 characters), from Google Jobs through SerpAPI, and from USAJOBS. The Jooble and SerpAPI terms on redistributing snippets have not been confirmed, so please check them before reusing or re-sharing these snippets.

No license has been chosen for this repository, and public availability does not grant permission to reuse its code, data or documents. Please contact me before reusing anything. The data comes from USAJOBS, Jooble, SerpAPI and other sources named above, and each source has its own terms.
