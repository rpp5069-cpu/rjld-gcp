# RJLD — GCP Architecture & Deployment Guide (v4)

**Religious Job Listings Dataset — Batch + Streaming + MLOps Edition**
Penn State Great Valley · D.Eng. Dissertation Research
Co-authored with Satish M. Srinivasan

---

## 0 · What changed in v4

| Concern | v3 (previous) | v4 (this version) |
|---|---|---|
| Ingestion | Cloud Run Job → direct BigQuery load, once a week | **Batch** producer (Cloud Run Job) + **Pub/Sub** + **Dataflow streaming** pipeline landing rows within seconds |
| Bulk re-processing | Manual notebook re-run | **Dataflow batch** pipeline (re-enrichment / backfill), triggered by Cloud Scheduler |
| Skill tagging | O*NET keyword mapping only | O*NET keyword mapping **+ Aim 2 multi-label transformer classifier** (Vertex AI) |
| Thematic analysis | None | Multi-label classification (BERT/RoBERTa) + co-occurrence/network analysis |
| Orchestration | Jupyter notebook (`Phase3_ONET_and_Dashboard_GCP.ipynb`) | **Vertex AI Pipelines (KFP v2)**, pure Python, no notebooks anywhere |
| Model lifecycle | N/A | Vertex AI Training, Experiments, Model Registry, Batch Prediction |
| Dashboard | Static HTML built by hand-run cell | Cloud Run Job step in the pipeline, rebuilt automatically after every scoring run |
| Credentials | `key.json` present in project folder | **Removed.** All services use attached service accounts (ADC). Never commit key files. |

The Jupyter notebook `Phase3_ONET_and_Dashboard_GCP.ipynb` is **retired**. Every cell it contained is now a standalone, testable, container-packaged Python module triggered by Cloud Scheduler, Pub/Sub, or Vertex AI Pipelines — nothing runs interactively.

---

## 1 · System diagram

```
                    ┌─────────────────────────────────────────────────────────────┐
                    │                     COLLECTION (batch)                      │
                    │  Cloud Scheduler (weekly) ──▶ Cloud Run Job: rjld-collector  │
                    │  USAJobs API + Jooble API ──▶ score/filter/dedup ──▶ publish │
                    └───────────────────────────────┬─────────────────────────────┘
                                                      │  JSON per posting
                                                      ▼
                                        ┌───────────────────────────┐
                                        │  Pub/Sub topic             │
                                        │  rjld-postings-raw          │
                                        └──────────┬──────────┬──────┘
                                                    │          │
                          (streaming, unbounded)    │          │  (archival snapshot)
                                                    ▼          ▼
                          ┌─────────────────────────────┐   ┌────────────────────┐
                          │ Dataflow STREAMING pipeline  │   │ GCS gs://…/snapshots│
                          │ rjld_dataflow_pipeline.py     │   │ (point-in-time JSON)│
                          │  --mode=streaming            │   └────────────────────┘
                          │  parse → dedupe check → O*NET │
                          │  enrich → 2 BQ sinks          │
                          └──────────┬───────────┬────────┘
                                     ▼           ▼
                     BigQuery `job_postings`   BigQuery `job_postings_enriched`
                        (raw, append-only)        (O*NET scored, truncate/merge)
                                     │
                                     │  Cloud Scheduler (nightly / on taxonomy change)
                                     ▼
                     ┌───────────────────────────────────┐
                     │ Dataflow BATCH pipeline             │
                     │ rjld_dataflow_pipeline.py --mode=batch│
                     │ full re-enrichment / backfill        │
                     └───────────────────────────────────┘

                    ┌────────────────────────────────────────────────────────────────┐
                    │                    AIM 2 — MLOps (Vertex AI Pipelines)          │
                    │                                                                  │
                    │  export_annotation_batch  →  [human annotation, out-of-band]     │
                    │        │                              │                          │
                    │        ▼                              ▼                          │
                    │  compute_iaa (κ)                annotation_gold (BQ)              │
                    │                                       │                          │
                    │                                       ▼                          │
                    │                          train (Vertex AI Custom Training,        │
                    │                           BERT/RoBERTa multi-label, Experiments)  │
                    │                                       │                          │
                    │                                       ▼                          │
                    │                          evaluate → Model Registry (gate on F1)   │
                    │                                       │                          │
                    │                                       ▼                          │
                    │                          batch_predict → job_postings_labeled     │
                    │                                       │                          │
                    │                                       ▼                          │
                    │                     cooccurrence/network → label_cooccurrence     │
                    │                                       │                          │
                    │                                       ▼                          │
                    │                          rebuild_dashboard → GCS (dashboard.html) │
                    └────────────────────────────────────────────────────────────────┘
```

---

## 2 · GCP services used

| Service | Role |
|---|---|
| Cloud Run Jobs | Batch collector; dashboard rebuild step |
| Pub/Sub | Decouples collection from storage; feeds streaming Dataflow job; dead-letter topic for malformed messages |
| Dataflow (Apache Beam) | Both the **streaming** pipeline (Pub/Sub → BigQuery, O*NET enrichment in-flight) and the **batch** pipeline (BigQuery → BigQuery, full re-enrichment/backfill) — one codebase, two run modes |
| BigQuery | System of record: `job_postings`, `job_postings_enriched`, `annotation_gold`, `iaa_metrics`, `job_postings_labeled`, `label_cooccurrence` |
| Vertex AI Custom Training | Fine-tunes the multi-label transformer (Aim 2) |
| Vertex AI Experiments | Tracks training runs, hyperparameters, per-label F1 |
| Vertex AI Model Registry | Versions the multi-label classifier |
| Vertex AI Pipelines (KFP v2) | Orchestrates the full Aim 2 DAG end-to-end and on a recurring schedule |
| Cloud Storage | Snapshots, exported annotation batches, model artifacts, dashboard HTML, network JSON |
| Secret Manager | `USAJOBS_KEY`, `USAJOBS_EMAIL`, `JOOBLE_KEY` |
| Artifact Registry | Container images for all Cloud Run Jobs, the Dataflow Flex Template, and the Vertex AI training/scoring containers |
| Cloud Scheduler | Triggers weekly collection, nightly batch re-enrichment, and periodic pipeline runs |

No Jupyter/Colab/Workbench notebook is used anywhere in this version.

---

## 3 · BigQuery schema

```
job_postings                 -- raw, append-only, written by the streaming Dataflow job
  dedup_key, title, organization, department, location, salary_min, salary_max,
  salary_raw, open_date, close_date, url, description_snippet, query_keyword,
  query_series, source, platform, retrieval_timestamp

job_postings_enriched        -- O*NET family scores + competency_tier
  (all of job_postings) + onet_basic_skills, onet_social_skills, onet_technical_skills,
  onet_complex_problem_solving_skills, onet_systems_skills, onet_resource_management_skills,
  onet_matched_skills, competency_tier

annotation_gold              -- Aim 2 human-labeled gold standard
  dedup_key, annotator_id, community_service, campus_ministry, spiritual_care,
  digital_facilitation, annotated_timestamp, notes

iaa_metrics                  -- inter-annotator agreement, computed per label
  label, metric_name (cohen_kappa | fleiss_kappa), n_annotators, n_items, value,
  computed_timestamp

job_postings_labeled         -- Aim 2 model output, one row per posting
  dedup_key, model_version, community_service_prob, campus_ministry_prob,
  spiritual_care_prob, digital_facilitation_prob, community_service, campus_ministry,
  spiritual_care, digital_facilitation, scored_timestamp

label_cooccurrence           -- Aim 2 network analysis
  label_a, label_b, n_cooccur, n_a, n_b, jaccard, pmi, computed_timestamp
```

`dedup_key` (md5 of lowercased title/organization/location) is the join key across every table.

---

## 4 · Repository layout

```
rjld/
├── ARCHITECTURE.md                  # this file
├── requirements-collector.txt       # thin: requests, google-cloud-{pubsub,storage,secretmanager}
├── requirements-pipeline.txt        # apache-beam[gcp], google-cloud-bigquery, pandas
├── requirements-ml.txt              # torch, transformers, scikit-learn, networkx, statsmodels
├── Dockerfile.collector             # Cloud Run Job — batch producer
├── Dockerfile.dashboard             # Cloud Run Job — dashboard rebuild
├── Dockerfile.training              # Vertex AI Custom Training container
├── Dockerfile.scoring               # Vertex AI Batch Prediction / co-occurrence container
├── Dockerfile.batch-reenrich        # Cloud Run Job — launches the nightly Dataflow batch re-enrichment
├── cloudbuild.yaml                  # builds + pushes all four images
├── rjld_gcp_setup.sh                # one-time infra bootstrap (Pub/Sub, BQ, Vertex, IAM)
├── rjld_labels.py                   # Aim 2 thematic label config
├── rjld_pubsub_utils.py             # publish/subscribe helpers shared by producer + Beam
├── rjld_api_collectors.py           # USAJobs + Jooble batch collector → Pub/Sub
├── rjld_onet_utils.py                # O*NET keyword mapping (dict-based, Beam-friendly)
├── rjld_dataflow_pipeline.py        # Apache Beam: --mode=streaming | --mode=batch
├── rjld_annotation_export.py        # Aim 2: build gold-standard batches, compute IAA
├── rjld_multilabel_train.py         # Aim 2: Vertex AI custom training entry point
├── rjld_multilabel_predict.py       # Aim 2: batch scoring → job_postings_labeled
├── rjld_cooccurrence.py             # Aim 2: co-occurrence + network export
├── rjld_vertex_pipeline.py          # Vertex AI Pipelines (KFP v2) DAG definition
└── dashboard_builder.py             # dashboard HTML, now with thematic label + network views
```

`Phase3_ONET_and_Dashboard_GCP.ipynb` and `key.json` should be **deleted** from the project. Do not commit service-account key files — every component below authenticates via its attached service account (Cloud Run, Dataflow worker, Vertex AI) or `gcloud auth application-default login` for local testing only.

---

## 5 · Deployment steps

### 5.1 Bootstrap infrastructure

```bash
bash rjld_gcp_setup.sh
```

This now provisions, in addition to the v3 resources (GCS bucket, BQ dataset, service account, Secret Manager secrets):

- Pub/Sub topic `rjld-postings-raw` and dead-letter topic `rjld-postings-raw-dlq`
- Pub/Sub subscription `rjld-postings-raw-sub` (pull, used by the Dataflow streaming job) with a dead-letter policy pointing at the DLQ
- Artifact Registry repo `rjld-images`
- Additional IAM roles: `roles/pubsub.publisher`, `roles/pubsub.subscriber`, `roles/dataflow.worker`, `roles/aiplatform.user`, `roles/artifactregistry.writer`
- Enables `pubsub.googleapis.com`, `dataflow.googleapis.com`, `aiplatform.googleapis.com`, `artifactregistry.googleapis.com`

### 5.2 Build and push containers

```bash
gcloud builds submit --config cloudbuild.yaml \
  --substitutions=_PROJECT_ID=rjld-gcp,_REGION=us-east1
```

Builds `rjld-collector`, `rjld-dashboard`, `rjld-training`, `rjld-scoring` into Artifact Registry.

### 5.3 Deploy the batch collector (Cloud Run Job) — unchanged pattern from v3

```bash
gcloud run jobs create rjld-collector \
  --image us-east1-docker.pkg.dev/rjld-gcp/rjld-images/rjld-collector \
  --region us-east1 \
  --set-env-vars GCP_PROJECT=rjld-gcp,GCS_BUCKET=rjld-gcp-rjld,BQ_DATASET=rjld,BQ_TABLE=job_postings,PUBSUB_TOPIC=rjld-postings-raw \
  --service-account rjld-sa@rjld-gcp.iam.gserviceaccount.com

gcloud scheduler jobs create http rjld-weekly \
  --schedule "0 6 * * 1" \
  --uri "https://run.googleapis.com/v2/projects/rjld-gcp/locations/us-east1/jobs/rjld-collector:run" \
  --oauth-service-account-email rjld-sa@rjld-gcp.iam.gserviceaccount.com \
  --location us-east1
```

### 5.4 Launch the streaming Dataflow pipeline (always-on)

```bash
python rjld_dataflow_pipeline.py \
  --mode=streaming \
  --project=rjld-gcp \
  --region=us-east1 \
  --temp_location=gs://rjld-gcp-rjld/dataflow/temp \
  --staging_location=gs://rjld-gcp-rjld/dataflow/staging \
  --runner=DataflowRunner \
  --subscription=projects/rjld-gcp/subscriptions/rjld-postings-raw-sub \
  --bq_dataset=rjld \
  --streaming
```

This job runs continuously (Dataflow keeps it alive) and lands each posting in `job_postings` and `job_postings_enriched` within seconds of the collector publishing it — no waiting for the weekly batch to finish.

### 5.5 Deploy + schedule the batch re-enrichment pipeline

`Dockerfile.batch-reenrich` builds a thin Cloud Run Job whose only role is to
submit `rjld_dataflow_pipeline.py --mode=batch --runner=DataflowRunner` to
Dataflow and exit — the actual re-enrichment then runs on Dataflow-managed
workers, the same way `rjld-collector` submits collection work without
doing the enrichment itself. This is deployed and scheduled exactly like
`rjld-collector`:

```bash
gcloud run jobs create rjld-batch-reenrich \
  --image us-east1-docker.pkg.dev/rjld-gcp/rjld-images/rjld-batch-reenrich:latest \
  --region us-east1 \
  --set-env-vars GCP_PROJECT=rjld-gcp,GCP_REGION=us-east1,GCS_BUCKET=rjld-gcp-rjld,BQ_DATASET=rjld \
  --service-account rjld-sa@rjld-gcp.iam.gserviceaccount.com \
  --task-timeout=7200

gcloud scheduler jobs create http rjld-reenrich-nightly \
  --schedule "0 3 * * *" \
  --uri "https://run.googleapis.com/v2/projects/rjld-gcp/locations/us-east1/jobs/rjld-batch-reenrich:run" \
  --oauth-service-account-email rjld-sa@rjld-gcp.iam.gserviceaccount.com \
  --location us-east1
```

This re-scores every historical row whenever the O*NET taxonomy changes, and
is also the backfill path for anything the streaming job's dead-letter
queue caught.

### 5.6 Run the Aim 2 MLOps pipeline

```bash
python rjld_vertex_pipeline.py \
  --project=rjld-gcp \
  --region=us-east1 \
  --pipeline_root=gs://rjld-gcp-rjld/vertex/pipeline_root \
  --submit
```

This compiles and submits the KFP v2 DAG described in §6. To run it on a recurring cadence (e.g., monthly retraining as new gold-standard annotations accumulate), create a `PipelineJobSchedule` — see the bottom of `rjld_vertex_pipeline.py`.

---

## 6 · Aim 2 — multi-label thematic classification

**Goal.** Quantify how often postings combine `community_service`, `campus_ministry`, `spiritual_care`, and `digital_facilitation` (or additional labels added later in `rjld_labels.py`), replacing manual tagging with a fine-tuned transformer and a reproducible, auditable annotation trail.

### 6.1 Gold-standard annotation (`rjld_annotation_export.py`)

- Pulls a stratified sample from `job_postings_enriched` (stratified by `source` and `competency_tier` so campus-ministry-heavy and digital-heavy postings aren't under-represented) and writes an annotation batch (CSV/JSONL with one blank column per label) to GCS.
- At least two independent annotators label each item with all applicable labels (multi-label, non-exclusive).
- `compute_inter_annotator_agreement()` loads each annotator's completed file, aligns on `dedup_key`, and computes **Cohen's κ** (two annotators) or **Fleiss' κ** (three or more) per label using `statsmodels`/`sklearn`, writing results to `iaa_metrics` so agreement is auditable per label rather than asserted once for the whole dataset.
- Only after IAA clears a documented threshold (e.g., κ ≥ 0.6, "substantial agreement") are annotations merged into `annotation_gold`.

### 6.2 Training (`rjld_multilabel_train.py`, run as a Vertex AI Custom Training job)

- Joins `annotation_gold` to `job_postings_enriched` for description text, does a stratified train/val/test split.
- Fine-tunes a transformer (`roberta-base` by default, `bert-base-uncased` selectable via `--model_name`) with a linear multi-label head, sigmoid activation, `BCEWithLogitsLoss` — each posting can carry any subset of the four labels simultaneously.
- Logs per-label precision/recall/F1, macro/micro F1, and Hamming loss to Vertex AI Experiments for every run.
- Saves the fine-tuned model + tokenizer to `gs://.../rjld/models/{run_id}/` and registers it in Vertex AI Model Registry.

### 6.3 Batch scoring (`rjld_multilabel_predict.py`)

- Loads the registered model, scores every row in `job_postings_enriched`, writes label probabilities and thresholded booleans to `job_postings_labeled`.

### 6.4 Co-occurrence & network analysis (`rjld_cooccurrence.py`)

- From `job_postings_labeled`, computes for every label pair: joint count, Jaccard similarity, and pointwise mutual information (PMI) — the last of these is what actually surfaces *unexpectedly* strong pairings rather than pairings that are common merely because both labels are individually common.
- Writes the pairwise table to `label_cooccurrence` and exports a node/edge JSON (`networkx` graph, edge-weighted by PMI) to GCS for the dashboard's network panel.

### 6.5 Orchestration (`rjld_vertex_pipeline.py`)

A five-component KFP v2 pipeline: `export_annotation_batch → train → evaluate (F1 gate) → batch_predict → cooccurrence → rebuild_dashboard`. The annotation step is a human-in-the-loop checkpoint — the pipeline pauses there in practice (annotators work outside the DAG) and a separate, lighter pipeline run picks up from `train` once `annotation_gold` has enough rows.

---

## 7 · Dashboard changes

`dashboard_builder.py` now reads `job_postings_labeled` and `label_cooccurrence` in addition to `job_postings_enriched`, and adds:

- A **thematic label filter** (multi-select) alongside the existing source/state/role filters.
- A **co-occurrence network panel** rendered from the GCS-exported JSON — nodes sized by label frequency, edges weighted by PMI, so hybrid role types (e.g., postings jointly tagged `spiritual_care` + `digital_facilitation`) are visible at a glance.

The dashboard rebuild itself is a Cloud Run Job (`Dockerfile.dashboard`) triggered as the last step of the Vertex AI pipeline, so it always reflects the latest model's output — no manual `files.download()` step, no notebook cell to re-run by hand.

---

## 8 · Security notes

- `key.json` has been removed from the project. Every component (Cloud Run Job, Dataflow worker, Vertex AI Custom Training/Prediction) runs under the `rjld-sa` service account attached at deploy time; Application Default Credentials handle auth automatically. Only use `gcloud auth application-default login` for local dry-runs, and never commit the resulting credentials file.
- Secrets (`USAJOBS_KEY`, `USAJOBS_EMAIL`, `JOOBLE_KEY`) stay in Secret Manager, unchanged from v3.
- The Pub/Sub dead-letter topic (`rjld-postings-raw-dlq`) means malformed messages are quarantined for inspection rather than silently dropped or crashing the streaming pipeline.
