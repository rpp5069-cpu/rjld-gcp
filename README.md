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
