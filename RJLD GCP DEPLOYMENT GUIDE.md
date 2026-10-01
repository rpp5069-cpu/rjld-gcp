# RJLD Pipeline — GCP Deployment Guide
**Religious Jobs Longitudinal Dataset · Penn State Great Valley D.Eng.**  
*Co-authored with Satish M. Srinivasan*

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Prerequisites](#2-prerequisites)
3. [Phase 0 — Project & Repository Setup](#3-phase-0--project--repository-setup)
4. [Phase 1 — GCP Infrastructure Bootstrap](#4-phase-1--gcp-infrastructure-bootstrap)
5. [Phase 2 — Credentials & Secret Manager](#5-phase-2--credentials--secret-manager)
6. [Phase 3 — Build & Deploy the Cloud Run Job](#6-phase-3--build--deploy-the-cloud-run-job)
7. [Phase 4 — Schedule Weekly Collection](#7-phase-4--schedule-weekly-collection)
8. [Phase 5 — Vertex AI Workbench (Phase 3 Notebook)](#8-phase-5--vertex-ai-workbench-phase-3-notebook)
9. [Phase 6 — Dashboard Publishing](#9-phase-6--dashboard-publishing)
10. [Phase 7 — Ongoing Operations](#10-phase-7--ongoing-operations)
11. [Monitoring & Alerting](#11-monitoring--alerting)
12. [Teardown](#12-teardown)
13. [Environment Variable Reference](#13-environment-variable-reference)
14. [File Manifest](#14-file-manifest)
15. [Troubleshooting](#15-troubleshooting)

---

## 1. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│  RJLD GCP Pipeline                                              │
│                                                                 │
│  Cloud Scheduler (weekly cron)                                  │
│       │                                                         │
│       ▼                                                         │
│  Cloud Run Job: rjld-collector                                  │
│       │  rjld_api_collectors.py  ──► USAJobs API               │
│       │                          ──► Jooble API                │
│       │                                                         │
│       ├──► BigQuery: rjld.job_postings          (raw)          │
│       ├──► GCS: rjld/snapshots/YYYYMMDD.json    (archive)      │
│       │                                                         │
│       ▼                                                         │
│  rjld_onet_utils.py                                             │
│       ├──► BigQuery: rjld.job_postings_enriched (O*NET)        │
│       │                                                         │
│       ▼                                                         │
│  dashboard_builder.py                                           │
│       └──► GCS: rjld/dashboards/rjld_dashboard_YYYYMMDD.html  │
│                                                                 │
│  Secret Manager                                                 │
│       ├── USAJOBS_KEY                                           │
│       ├── USAJOBS_EMAIL                                         │
│       └── JOOBLE_KEY                                            │
└─────────────────────────────────────────────────────────────────┘
```

**Data flow summary:**

| Step | Service | Input | Output |
|------|---------|-------|--------|
| 1. Collect | Cloud Run Job | USAJobs + Jooble APIs | BQ `rjld.job_postings` + GCS JSON snapshot |
| 2. Enrich | Cloud Run Job / Notebook | BQ `rjld.job_postings` | BQ `rjld.job_postings_enriched` |
| 3. Dashboard | Notebook / Cloud Run Job | BQ `rjld.job_postings_enriched` | GCS HTML blob |
| 4. Schedule | Cloud Scheduler | — | Triggers Cloud Run Job every Monday 06:00 UTC |

---

## 2. Prerequisites

### 2.1 Accounts & Access

| Requirement | Notes |
|-------------|-------|
| GCP project with billing enabled | `roles/owner` or `roles/editor` on the project |
| USAJobs API key + registered email | Register at [developer.usajobs.gov](https://developer.usajobs.gov) |
| Jooble API key | Register at [jooble.org/api/index](https://jooble.org/api/index) |
| gcloud CLI ≥ 460.0.0 | `gcloud version` to check |
| Docker (local builds only) | Not needed if using Cloud Build |
| Python 3.11+ (notebook only) | Vertex AI Workbench provides this |

### 2.2 Verify gcloud CLI

```bash
# Check version
gcloud version

# Log in (human account for initial setup)
gcloud auth login

# Set application-default credentials (for local Python use)
gcloud auth application-default login
```

### 2.3 Install bq CLI (if missing)

The `bq` command is part of the Google Cloud SDK. It is available in Cloud Shell by default.

```bash
# Verify
bq version

# If missing, reinstall Cloud SDK:
# https://cloud.google.com/sdk/docs/install
```

---

## 3. Phase 0 — Project & Repository Setup

### 3.1 Create or select a GCP project

```bash
# Option A — use an existing project
gcloud config set project YOUR_PROJECT_ID

# Option B — create a new project
gcloud projects create rjld-pipeline --name="RJLD Pipeline"
gcloud config set project rjld-pipeline

# Link billing (required for Cloud Run, BigQuery, Secret Manager)
# Do this in the Console: Billing → Link a billing account
# Or via CLI (requires billing account ID):
gcloud billing projects link rjld-pipeline \
    --billing-account=XXXXXX-XXXXXX-XXXXXX
```

### 3.2 Export environment variables

Set these once per shell session (or add to your `.bashrc` / Cloud Shell profile).
Every `gcloud` and `bq` command in this guide uses them.

```bash
export GCP_PROJECT="YOUR_PROJECT_ID"        # ← your actual project ID
export GCP_REGION="us-east1"                # change if preferred
export GCS_BUCKET="${GCP_PROJECT}-rjld"     # globally unique bucket name
export BQ_DATASET="rjld"
export BQ_TABLE="job_postings"
export BQ_ENRICHED="job_postings_enriched"
export SA_NAME="rjld-sa"
export SA_EMAIL="${SA_NAME}@${GCP_PROJECT}.iam.gserviceaccount.com"
export IMAGE="gcr.io/${GCP_PROJECT}/rjld-collector"
```

### 3.3 Prepare the project directory

Upload or clone all pipeline files into a single directory. The directory must contain exactly these files before building the Docker image:

```
rjld_gcp/
├── rjld_api_collectors.py
├── rjld_onet_utils.py
├── dashboard_builder.py
├── requirements.txt
├── Dockerfile
├── rjld_gcp_setup.sh
├── Phase3_ONET_and_Dashboard_GCP.ipynb
└── RJLD_GCP_DEPLOYMENT_GUIDE.md   ← this file
```

In Cloud Shell:

```bash
mkdir -p ~/rjld_gcp && cd ~/rjld_gcp
# Upload files via Cloud Shell Editor (File → Upload) or drag-and-drop
# Verify
ls -1
```

---

## 4. Phase 1 — GCP Infrastructure Bootstrap

Run the bootstrap script, **or** execute each section manually (both produce identical results). The script is idempotent — safe to re-run.

### 4.1 Automated bootstrap (recommended)

```bash
cd ~/rjld_gcp

# Set variables first (see Phase 0 Step 3.2), then:
bash rjld_gcp_setup.sh
```

Expected output (abbreviated):

```
=== RJLD GCP Setup ===
Project : YOUR_PROJECT_ID
>> Enabling APIs...
>> Creating GCS bucket gs://YOUR_PROJECT_ID-rjld ...
   Created.
>> Creating BigQuery dataset rjld ...
   Created.
>> Creating service account rjld-sa@YOUR_PROJECT_ID.iam.gserviceaccount.com ...
   Created.
>> Granting IAM roles ...
>> Creating Secret Manager secrets...
   Created secret: USAJOBS_KEY
   Created secret: USAJOBS_EMAIL
   Created secret: JOOBLE_KEY
=== Setup complete. Next steps: ===
```

### 4.2 Manual bootstrap (step-by-step alternative)

Skip this section if you ran the script above.

#### 4.2.1 Enable APIs

```bash
gcloud services enable \
    bigquery.googleapis.com \
    storage.googleapis.com \
    secretmanager.googleapis.com \
    run.googleapis.com \
    cloudscheduler.googleapis.com \
    cloudbuild.googleapis.com \
    containerregistry.googleapis.com \
    --project="${GCP_PROJECT}"
```

Propagation takes 30–60 seconds. Verify:

```bash
gcloud services list --enabled --project="${GCP_PROJECT}" \
    --filter="name:(bigquery OR storage OR secretmanager OR run OR scheduler OR cloudbuild)"
```

#### 4.2.2 Create the GCS bucket

```bash
gcloud storage buckets create "gs://${GCS_BUCKET}" \
    --project="${GCP_PROJECT}" \
    --location="${GCP_REGION}" \
    --uniform-bucket-level-access

# Verify
gcloud storage buckets describe "gs://${GCS_BUCKET}"
```

#### 4.2.3 Create the BigQuery dataset

```bash
bq --project_id="${GCP_PROJECT}" mk \
    --dataset \
    --location="${GCP_REGION}" \
    --description="RJLD — Religious Jobs Longitudinal Dataset" \
    "${GCP_PROJECT}:${BQ_DATASET}"

# Verify
bq --project_id="${GCP_PROJECT}" show --dataset "${BQ_DATASET}"
```

#### 4.2.4 Create the service account

```bash
gcloud iam service-accounts create "${SA_NAME}" \
    --display-name="RJLD Pipeline Service Account" \
    --project="${GCP_PROJECT}"

# Verify
gcloud iam service-accounts describe "${SA_EMAIL}" --project="${GCP_PROJECT}"
```

#### 4.2.5 Grant IAM roles

```bash
for ROLE in \
    roles/bigquery.dataEditor \
    roles/bigquery.jobUser \
    roles/storage.objectAdmin \
    roles/secretmanager.secretAccessor \
    roles/run.invoker; do
  gcloud projects add-iam-policy-binding "${GCP_PROJECT}" \
      --member="serviceAccount:${SA_EMAIL}" \
      --role="${ROLE}" \
      --condition=None \
      --quiet
  echo "Granted ${ROLE}"
done
```

Role explanation:

| Role | Purpose |
|------|---------|
| `bigquery.dataEditor` | Read/write BQ tables |
| `bigquery.jobUser` | Run BQ query and load jobs |
| `storage.objectAdmin` | Upload HTML + JSON to GCS |
| `secretmanager.secretAccessor` | Read API keys from Secret Manager |
| `run.invoker` | Allow Cloud Scheduler to trigger the Cloud Run Job |

#### 4.2.6 Create Secret Manager secrets (empty shells)

```bash
for SECRET in USAJOBS_KEY USAJOBS_EMAIL JOOBLE_KEY; do
  gcloud secrets create "${SECRET}" \
      --project="${GCP_PROJECT}" \
      --replication-policy="automatic"
done
```

---

## 5. Phase 2 — Credentials & Secret Manager

Populate the three secrets created above. **Do not paste API keys into code files or environment variables visible in Cloud Run Job definitions** — Secret Manager is the correct store.

### 5.1 Populate secrets

```bash
# USAJobs API key
echo -n "YOUR_USAJOBS_API_KEY" | \
    gcloud secrets versions add USAJOBS_KEY \
        --data-file=- \
        --project="${GCP_PROJECT}"

# USAJobs registered email address
echo -n "your.email@university.edu" | \
    gcloud secrets versions add USAJOBS_EMAIL \
        --data-file=- \
        --project="${GCP_PROJECT}"

# Jooble API key
echo -n "YOUR_JOOBLE_API_KEY" | \
    gcloud secrets versions add JOOBLE_KEY \
        --data-file=- \
        --project="${GCP_PROJECT}"
```

### 5.2 Verify secrets are readable

```bash
# Each command should print the secret value — confirm it looks correct
gcloud secrets versions access latest \
    --secret="USAJOBS_KEY" --project="${GCP_PROJECT}"

gcloud secrets versions access latest \
    --secret="USAJOBS_EMAIL" --project="${GCP_PROJECT}"

gcloud secrets versions access latest \
    --secret="JOOBLE_KEY" --project="${GCP_PROJECT}"
```

### 5.3 Confirm service account can access secrets

```bash
# Impersonate the SA and attempt a read (requires your account to have
# roles/iam.serviceAccountTokenCreator on the project)
gcloud secrets versions access latest \
    --secret="USAJOBS_KEY" \
    --project="${GCP_PROJECT}" \
    --impersonate-service-account="${SA_EMAIL}"
```

Expected output: the secret value with no errors. If you see a permissions error, re-run Step 4.2.5 to re-bind `roles/secretmanager.secretAccessor`.

---

## 6. Phase 3 — Build & Deploy the Cloud Run Job

### 6.1 Build the container image with Cloud Build

Run from inside the `rjld_gcp/` directory (which contains the `Dockerfile`):

```bash
cd ~/rjld_gcp

gcloud builds submit \
    --tag "${IMAGE}" \
    --project="${GCP_PROJECT}"
```

Cloud Build uploads the directory, runs `docker build`, and pushes the image to Container Registry. Typical build time: 3–5 minutes (mostly pip install).

Verify the image exists:

```bash
gcloud container images list-tags "${IMAGE}" --project="${GCP_PROJECT}"
```

### 6.2 Create the Cloud Run Job

```bash
gcloud run jobs create rjld-collector \
    --image="${IMAGE}" \
    --region="${GCP_REGION}" \
    --service-account="${SA_EMAIL}" \
    --set-env-vars="GCP_PROJECT=${GCP_PROJECT},\
GCS_BUCKET=${GCS_BUCKET},\
BQ_DATASET=${BQ_DATASET},\
BQ_TABLE=${BQ_TABLE},\
BQ_ENRICHED=${BQ_ENRICHED}" \
    --memory=2Gi \
    --cpu=2 \
    --task-timeout=3600 \
    --max-retries=2 \
    --project="${GCP_PROJECT}"
```

Parameter notes:

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `--memory=2Gi` | 2 GiB | Phase 1 Deep Search loads up to ~50k records into memory |
| `--cpu=2` | 2 vCPU | Pandas enrichment benefits from extra CPU |
| `--task-timeout=3600` | 60 min | USAJobs 200-page × 16 keywords can take 30–45 min |
| `--max-retries=2` | 2 | Retries transient API timeouts automatically |

### 6.3 Run the job manually (first execution / smoke test)

```bash
gcloud run jobs execute rjld-collector \
    --region="${GCP_REGION}" \
    --project="${GCP_PROJECT}" \
    --wait
```

`--wait` blocks until the job completes and streams logs to your terminal.

### 6.4 Verify the first collection

```bash
# Check BigQuery row count
bq query --project_id="${GCP_PROJECT}" --use_legacy_sql=false \
    "SELECT COUNT(*) AS total, MIN(retrieval_timestamp) AS earliest,
            MAX(retrieval_timestamp) AS latest
     FROM \`${GCP_PROJECT}.${BQ_DATASET}.${BQ_TABLE}\`"

# Check GCS snapshot
gcloud storage ls "gs://${GCS_BUCKET}/rjld/snapshots/"

# Check enriched table
bq query --project_id="${GCP_PROJECT}" --use_legacy_sql=false \
    "SELECT competency_tier, COUNT(*) AS n
     FROM \`${GCP_PROJECT}.${BQ_DATASET}.${BQ_ENRICHED}\`
     GROUP BY 1 ORDER BY 2 DESC"
```

### 6.5 Inspect job logs

```bash
# Stream logs from the most recent execution
gcloud logging read \
    "resource.type=cloud_run_job AND resource.labels.job_name=rjld-collector" \
    --project="${GCP_PROJECT}" \
    --limit=200 \
    --format="value(textPayload)" \
    --order=asc
```

---

## 7. Phase 4 — Schedule Weekly Collection

### 7.1 Create the Cloud Scheduler job

The scheduler sends an authenticated HTTP POST to the Cloud Run Jobs API every Monday at 06:00 UTC.

```bash
gcloud scheduler jobs create http rjld-weekly \
    --location="${GCP_REGION}" \
    --schedule="0 6 * * 1" \
    --uri="https://run.googleapis.com/v2/projects/${GCP_PROJECT}/locations/${GCP_REGION}/jobs/rjld-collector:run" \
    --message-body="{}" \
    --oauth-service-account-email="${SA_EMAIL}" \
    --oauth-token-scope="https://www.googleapis.com/auth/cloud-platform" \
    --time-zone="UTC" \
    --attempt-deadline="3700s" \
    --project="${GCP_PROJECT}"
```

### 7.2 Trigger a manual scheduler test

```bash
gcloud scheduler jobs run rjld-weekly \
    --location="${GCP_REGION}" \
    --project="${GCP_PROJECT}"
```

### 7.3 Verify the scheduler job

```bash
gcloud scheduler jobs describe rjld-weekly \
    --location="${GCP_REGION}" \
    --project="${GCP_PROJECT}"
```

Check the `lastAttemptTime` and `status.code` fields after triggering.

### 7.4 Modify the schedule (if needed)

```bash
# Change to Fridays at 08:00 UTC
gcloud scheduler jobs update http rjld-weekly \
    --location="${GCP_REGION}" \
    --schedule="0 8 * * 5" \
    --project="${GCP_PROJECT}"
```

---

## 8. Phase 5 — Vertex AI Workbench (Phase 3 Notebook)

The Phase 3 notebook (`Phase3_ONET_and_Dashboard_GCP.ipynb`) is used for interactive O\*NET enrichment analysis, longitudinal queries, and one-off dashboard rebuilds. It is separate from the automated Cloud Run Job pipeline and can be run on demand.

### 8.1 Create a Vertex AI Workbench instance

```bash
gcloud workbench instances create rjld-workbench \
    --project="${GCP_PROJECT}" \
    --location="${GCP_REGION}-b" \
    --machine-type="n1-standard-4" \
    --vm-image-project="deeplearning-platform-release" \
    --vm-image-family="common-cpu-notebooks" \
    --service-account="${SA_EMAIL}"
```

This takes 3–5 minutes. The service account attachment means all GCP calls inside the notebook authenticate automatically via ADC — no key files or `gcloud auth` needed inside the notebook.

### 8.2 Open the Workbench instance

```bash
# Get the URL
gcloud workbench instances describe rjld-workbench \
    --project="${GCP_PROJECT}" \
    --location="${GCP_REGION}-b" \
    --format="value(state,proxyUri)"
```

Navigate to the printed `proxyUri` in your browser (or open via Cloud Console → Vertex AI → Workbench).

### 8.3 Upload the notebook and helper modules

In the JupyterLab file browser, upload:

```
Phase3_ONET_and_Dashboard_GCP.ipynb
rjld_api_collectors.py
rjld_onet_utils.py
dashboard_builder.py
```

All four files must be in the same directory for the notebook's imports to resolve.

### 8.4 Install dependencies in the notebook kernel

The first time only, open a terminal in JupyterLab and run:

```bash
pip install -q \
    google-cloud-bigquery \
    google-cloud-storage \
    google-cloud-secret-manager \
    db-dtypes \
    pyarrow \
    pandas
```

Or run the commented-out pip cell at the top of the notebook.

### 8.5 Configure the notebook

In **Cell 0** of the notebook, set:

```python
GCP_PROJECT = "YOUR_PROJECT_ID"     # ← your actual project ID
GCS_BUCKET  = "YOUR_PROJECT_ID-rjld"  # ← your actual bucket name
```

All other cells derive their values from these two variables. Leave `BQ_DATASET`, `BQ_TABLE`, and `BQ_ENRICHED` at their defaults unless you customised them during setup.

### 8.6 Run the notebook

Execute cells in order (Run → Run All Cells, or Shift+Enter through each):

| Cell | What it does |
|------|-------------|
| 0 — Config | Sets project variables, exports to `os.environ` |
| 1 — Auth | Confirms ADC credentials via `google.auth.default()` |
| 2 — Imports | Imports all three helper modules |
| 3 — Load BQ | Reads `rjld.job_postings` into `df_raw` |
| 3a — Preview | `display(df_raw.head(5))`, source breakdown |
| 4 — (Optional) Collect | Un-comment to trigger a live collection from the notebook |
| 5 — O\*NET Enrich | Runs `enrich_and_write_bigquery()`, writes `rjld.job_postings_enriched` |
| 5a — Tier Distribution | Prints tier counts and fractions |
| 5b — Skill Family Summary | Mean and max O\*NET family scores |
| 5c — Salary Audit | Non-null counts and range for salary columns |
| 6 — Dashboard | Builds HTML, writes `/tmp/rjld_dashboard.html`, uploads to GCS |
| 6a — Signed URL | Optional: generates a 7-day signed URL for sharing |
| 7 — BQ Verify | Confirms row counts and modification timestamps |
| 8 — (Optional) CSV Export | Un-comment to export enriched CSV to GCS |
| 9 — Longitudinal Query | Weekly posting volume × competency tier from BQ SQL |
| 10 — Summary | Prints a final run summary block |

---

## 9. Phase 6 — Dashboard Publishing

The dashboard is a single self-contained HTML file uploaded to GCS by the notebook (Cell 6) and by every Cloud Run Job execution.

### 9.1 List available dashboards

```bash
gcloud storage ls "gs://${GCS_BUCKET}/rjld/dashboards/"
```

### 9.2 Download a dashboard for local inspection

```bash
gcloud storage cp \
    "gs://${GCS_BUCKET}/rjld/dashboards/rjld_dashboard_YYYYMMDD_HHMM.html" \
    /tmp/rjld_dashboard.html

# Open in browser (macOS)
open /tmp/rjld_dashboard.html

# Open in browser (Linux)
xdg-open /tmp/rjld_dashboard.html
```

### 9.3 Share via signed URL (private access, time-limited)

```bash
# Valid for 7 days — no bucket ACL changes required
BLOB="rjld/dashboards/rjld_dashboard_YYYYMMDD_HHMM.html"

gcloud storage sign-url \
    "gs://${GCS_BUCKET}/${BLOB}" \
    --duration=7d \
    --project="${GCP_PROJECT}"
```

The printed HTTPS URL can be shared with collaborators directly.

### 9.4 Make the dashboard publicly accessible (optional)

Only do this if the dataset is appropriate for public access.

```bash
# Make a specific object public
gcloud storage objects update \
    "gs://${GCS_BUCKET}/rjld/dashboards/rjld_dashboard_YYYYMMDD_HHMM.html" \
    --add-acl-grant=entity=allUsers,role=READER

# The public URL will be:
# https://storage.googleapis.com/${GCS_BUCKET}/rjld/dashboards/rjld_dashboard_YYYYMMDD_HHMM.html
```

---

## 10. Phase 7 — Ongoing Operations

### 10.1 Rebuild and redeploy after code changes

After editing any `.py` file:

```bash
cd ~/rjld_gcp

# Rebuild the image
gcloud builds submit \
    --tag "${IMAGE}" \
    --project="${GCP_PROJECT}"

# Update the Cloud Run Job to use the new image
gcloud run jobs update rjld-collector \
    --image="${IMAGE}" \
    --region="${GCP_REGION}" \
    --project="${GCP_PROJECT}"

# Run immediately to test
gcloud run jobs execute rjld-collector \
    --region="${GCP_REGION}" \
    --project="${GCP_PROJECT}" \
    --wait
```

### 10.2 Rotate API keys

```bash
# Add a new version of the secret (old version remains but is superseded)
echo -n "NEW_API_KEY_VALUE" | \
    gcloud secrets versions add USAJOBS_KEY \
        --data-file=- \
        --project="${GCP_PROJECT}"

# Disable the old version (optional)
gcloud secrets versions disable 1 \
    --secret="USAJOBS_KEY" \
    --project="${GCP_PROJECT}"
```

### 10.3 Run a historical backfill

To re-collect a longer date window or add new keywords, trigger the job directly:

```bash
gcloud run jobs execute rjld-collector \
    --region="${GCP_REGION}" \
    --project="${GCP_PROJECT}" \
    --wait
```

The job uses `WRITE_APPEND` for the raw table and `WRITE_TRUNCATE` for the enriched table, so re-running adds new records to the raw table and rebuilds the enriched view.

### 10.4 Pause or resume the weekly schedule

```bash
# Pause
gcloud scheduler jobs pause rjld-weekly \
    --location="${GCP_REGION}" \
    --project="${GCP_PROJECT}"

# Resume
gcloud scheduler jobs resume rjld-weekly \
    --location="${GCP_REGION}" \
    --project="${GCP_PROJECT}"
```

### 10.5 BigQuery maintenance queries

```bash
# Row counts by source and collection week
bq query --project_id="${GCP_PROJECT}" --use_legacy_sql=false "
SELECT
  source,
  DATE_TRUNC(DATE(TIMESTAMP(retrieval_timestamp)), WEEK) AS week,
  COUNT(*) AS n
FROM \`${GCP_PROJECT}.${BQ_DATASET}.${BQ_TABLE}\`
GROUP BY 1, 2
ORDER BY 2 DESC, 3 DESC
LIMIT 40
"

# Competency tier trend (enriched table)
bq query --project_id="${GCP_PROJECT}" --use_legacy_sql=false "
SELECT
  DATE_TRUNC(DATE(TIMESTAMP(retrieval_timestamp)), WEEK) AS week,
  competency_tier,
  COUNT(*) AS n,
  ROUND(AVG(relevance_score), 3) AS avg_relevance
FROM \`${GCP_PROJECT}.${BQ_DATASET}.${BQ_ENRICHED}\`
GROUP BY 1, 2
ORDER BY 1 DESC, 2
LIMIT 60
"

# Salary coverage audit
bq query --project_id="${GCP_PROJECT}" --use_legacy_sql=false "
SELECT
  COUNTIF(salary_min IS NOT NULL) AS has_salary_min,
  COUNTIF(salary_raw IS NOT NULL) AS has_salary_raw,
  COUNT(*) AS total,
  ROUND(AVG(CAST(salary_min AS FLOAT64)), 0) AS avg_salary_min
FROM \`${GCP_PROJECT}.${BQ_DATASET}.${BQ_ENRICHED}\`
"
```

---

## 11. Monitoring & Alerting

### 11.1 Create a log-based alert for job failures

```bash
# Create a log-based metric for Cloud Run Job failures
gcloud logging metrics create rjld_job_failures \
    --description="RJLD Cloud Run Job failure count" \
    --log-filter='resource.type="cloud_run_job"
resource.labels.job_name="rjld-collector"
severity>=ERROR' \
    --project="${GCP_PROJECT}"
```

Then in Cloud Console → Monitoring → Alerting → Create Policy, add a condition on the `rjld_job_failures` metric with threshold > 0, and configure an email notification channel.

### 11.2 View recent job execution history

```bash
gcloud run jobs executions list \
    --job=rjld-collector \
    --region="${GCP_REGION}" \
    --project="${GCP_PROJECT}" \
    --limit=10
```

### 11.3 Monitor BigQuery slot usage

```bash
bq query --project_id="${GCP_PROJECT}" --use_legacy_sql=false "
SELECT
  job_id,
  creation_time,
  total_bytes_processed,
  total_slot_ms,
  state
FROM \`region-${GCP_REGION}\`.INFORMATION_SCHEMA.JOBS
WHERE job_type = 'LOAD'
  AND creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
ORDER BY creation_time DESC
LIMIT 20
"
```

---

## 12. Teardown

Run these commands to completely remove all RJLD GCP resources. **This is irreversible.**

```bash
# 1. Delete Cloud Scheduler job
gcloud scheduler jobs delete rjld-weekly \
    --location="${GCP_REGION}" \
    --project="${GCP_PROJECT}" \
    --quiet

# 2. Delete Cloud Run Job
gcloud run jobs delete rjld-collector \
    --region="${GCP_REGION}" \
    --project="${GCP_PROJECT}" \
    --quiet

# 3. Delete container image
gcloud container images delete "${IMAGE}" \
    --project="${GCP_PROJECT}" \
    --force-delete-tags \
    --quiet

# 4. Delete BigQuery dataset and all tables
bq rm --project_id="${GCP_PROJECT}" \
    --recursive \
    --force \
    "${BQ_DATASET}"

# 5. Delete GCS bucket and all objects
gcloud storage rm --recursive "gs://${GCS_BUCKET}"

# 6. Delete secrets
for SECRET in USAJOBS_KEY USAJOBS_EMAIL JOOBLE_KEY; do
  gcloud secrets delete "${SECRET}" \
      --project="${GCP_PROJECT}" \
      --quiet
done

# 7. Delete service account
gcloud iam service-accounts delete "${SA_EMAIL}" \
    --project="${GCP_PROJECT}" \
    --quiet

# 8. (Optional) Delete Vertex AI Workbench instance
gcloud workbench instances delete rjld-workbench \
    --project="${GCP_PROJECT}" \
    --location="${GCP_REGION}-b" \
    --quiet

echo "Teardown complete."
```

---

## 13. Environment Variable Reference

All pipeline modules read these from `os.environ`. Set them in your shell, in the Cloud Run Job definition, or in the notebook's Cell 0.

| Variable | Default | Description |
|----------|---------|-------------|
| `GCP_PROJECT` | *(required)* | GCP project ID |
| `GCS_BUCKET` | *(required)* | GCS bucket for snapshots and dashboards |
| `BQ_DATASET` | `rjld` | BigQuery dataset name |
| `BQ_TABLE` | `job_postings` | Raw postings table |
| `BQ_ENRICHED` | `job_postings_enriched` | O\*NET-enriched postings table |
| `GCP_REGION` | `us-east1` | Region for all GCP resources |

Secret Manager secrets (not environment variables — read via `get_secret()`):

| Secret Name | Description |
|-------------|-------------|
| `USAJOBS_KEY` | USAJobs API key |
| `USAJOBS_EMAIL` | USAJobs registered email address |
| `JOOBLE_KEY` | Jooble API key |

---

## 14. File Manifest

| File | Role | Modified from original? |
|------|------|------------------------|
| `rjld_api_collectors.py` | USAJobs + Jooble collection; scoring; dedup; BQ + GCS write | Infra layer only; collection logic unchanged |
| `rjld_onet_utils.py` | O\*NET enrichment; salary backfill; BQ read/write helpers | Infra layer only; taxonomy and tier logic unchanged |
| `dashboard_builder.py` | Self-contained HTML dashboard builder; GCS upload | Infra layer only; all chart/table logic unchanged |
| `Phase3_ONET_and_Dashboard_GCP.ipynb` | Interactive notebook for enrichment, analysis, dashboard | Fully rewritten for GCP; 10 sections, 33 cells |
| `Dockerfile` | Cloud Run Job container definition | New |
| `requirements.txt` | Python dependencies including GCP client libraries | New |
| `rjld_gcp_setup.sh` | One-time infrastructure bootstrap script | New |
| `RJLD_GCP_DEPLOYMENT_GUIDE.md` | This document | New |

---

## 15. Troubleshooting

### "Permission denied" on Secret Manager

```
google.api_core.exceptions.PermissionDenied: 403 Permission denied on resource ...
```

The service account is missing `roles/secretmanager.secretAccessor`. Re-run:

```bash
gcloud projects add-iam-policy-binding "${GCP_PROJECT}" \
    --member="serviceAccount:${SA_EMAIL}" \
    --role="roles/secretmanager.secretAccessor" \
    --condition=None
```

---

### "Table not found" on first BQ read

The raw table (`rjld.job_postings`) does not exist until the first successful collection run. Run the Cloud Run Job manually (Step 6.3) before opening the notebook.

---

### Cloud Run Job times out

Default task timeout is 3600 seconds. If the USAJobs Deep Search (200 pages × 16 keywords) consistently exceeds this, increase the timeout:

```bash
gcloud run jobs update rjld-collector \
    --task-timeout=7200 \
    --region="${GCP_REGION}" \
    --project="${GCP_PROJECT}"
```

---

### BigQuery load job fails with "schema mismatch"

The raw table schema is auto-detected on first write. Subsequent writes must be compatible. If the API response structure changes (new fields, type changes), truncate the table and re-load:

```bash
bq rm --project_id="${GCP_PROJECT}" \
    --table "${BQ_DATASET}.${BQ_TABLE}"
# Then re-run the Cloud Run Job
```

---

### Dashboard HTML is blank / Chart.js fails to load

The `CHART_JS_B64` constant in `dashboard_builder.py` is a truncated placeholder (to keep the repository compact). Replace it with the full base64-encoded Chart.js 4.4.4 source, or set the `_CHARTJS_CDN` fallback to load from cdnjs at build time. See the comment block at the top of `dashboard_builder.py` for instructions.

---

### Notebook import errors (`ModuleNotFoundError`)

Confirm all four `.py` files are in the same directory as the notebook:

```bash
ls -1 ~/rjld_gcp/*.py
```

If using a subdirectory, add the path explicitly:

```python
import sys
sys.path.insert(0, "/home/jupyter/rjld_gcp")
```

---

*Last updated: July 2026 · RJLD Pipeline GCP Edition · Penn State Great Valley D.Eng.*
