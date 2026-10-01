"""
rjld_vertex_pipeline.py
---------------------------
Vertex AI Pipelines (KFP v2) definition orchestrating the full Aim 2 MLOps
workflow end-to-end. Pure Python — compiled to a pipeline spec and submitted
to Vertex AI; no notebook involved at any stage.

DAG:
    export_annotation_batch
            │  (human annotation happens out-of-band; see
            │   rjld_annotation_export.py — this pipeline resumes at
            │   `train` once annotation_gold has enough rows)
            ▼
          train  ──▶  evaluate (gate: f1_macro >= MIN_F1_TO_REGISTER)
                             │
                             ▼
                      register_model (Vertex AI Model Registry)
                             │
                             ▼
                      batch_predict  ──▶  job_postings_labeled
                             │
                             ▼
                      cooccurrence   ──▶  label_cooccurrence + network JSON
                             │
                             ▼
                      rebuild_dashboard ──▶ GCS dashboard.html

Each step is a lightweight KFP component built with @component (containerized
automatically by KFP from the referenced base image) so this file, plus the
four Dockerfiles, is the entire orchestration surface — no ipynb, no manual
cell execution.

Usage:
    python rjld_vertex_pipeline.py --project=YOUR_PROJECT_ID --region=us-east1 \\
        --pipeline_root=gs://YOUR_BUCKET/vertex/pipeline_root --submit

    # Recurring schedule (e.g. monthly retraining):
    python rjld_vertex_pipeline.py --project=YOUR_PROJECT_ID --region=us-east1 \\
        --pipeline_root=gs://YOUR_BUCKET/vertex/pipeline_root \\
        --schedule="0 5 1 * *" --submit
"""

import argparse
import logging

from kfp import dsl, compiler
from rjld_labels import DEFAULT_ANNOTATION_BATCH_SIZE

logger = logging.getLogger(__name__)

TRAINING_IMAGE = "us-east1-docker.pkg.dev/{project}/rjld-images/rjld-training:latest"
SCORING_IMAGE  = "us-east1-docker.pkg.dev/{project}/rjld-images/rjld-scoring:latest"
DASHBOARD_IMAGE = "us-east1-docker.pkg.dev/{project}/rjld-images/rjld-dashboard:latest"

MIN_F1_TO_REGISTER = 0.55


@dsl.container_component
def export_annotation_batch_op(project: str, bq_dataset: str, bucket: str, n_per_label: int):
    return dsl.ContainerSpec(
        image=SCORING_IMAGE.format(project=project),
        command=["python", "-c",
                 "import sys; "
                 "from rjld_annotation_export import export_annotation_batch; "
                 "n = int(sys.argv[1]); proj = sys.argv[2]; ds = sys.argv[3]; bkt = sys.argv[4]; "
                 "print(export_annotation_batch(n_per_label=n, project_id=proj, dataset=ds, bucket=bkt))"],
        args=[n_per_label, project, bq_dataset, bucket],
    )


@dsl.container_component
def train_op(project: str, region: str, bq_dataset: str, model_name: str,
             epochs: int, output_gcs_dir: str, experiment: str):
    return dsl.ContainerSpec(
        image=TRAINING_IMAGE.format(project=project),
        command=["python", "rjld_multilabel_train.py"],
        args=[
            "--project", project, "--region", region, "--bq_dataset", bq_dataset,
            "--model_name", model_name, "--epochs", str(epochs),
            "--output_gcs_dir", output_gcs_dir, "--experiment", experiment,
        ],
    )


@dsl.component(base_image="python:3.11-slim", packages_to_install=["google-cloud-storage"])
def evaluate_gate_op(model_gcs_dir: str, min_f1_macro: float) -> bool:
    """Reads metrics.json written by rjld_multilabel_train.py and gates registration on f1_macro."""
    import json
    from google.cloud import storage

    bucket_name, _, prefix = model_gcs_dir[5:].partition("/")
    client = storage.Client()
    blob = client.bucket(bucket_name).blob(f"{prefix}/metrics.json")
    metrics = json.loads(blob.download_as_text())
    f1_macro = metrics.get("eval_f1_macro", metrics.get("f1_macro", 0.0))
    print(f"f1_macro={f1_macro:.4f} (gate={min_f1_macro})")
    return f1_macro >= min_f1_macro


@dsl.container_component
def batch_predict_op(project: str, bq_dataset: str, model_gcs_dir: str, model_version: str):
    return dsl.ContainerSpec(
        image=SCORING_IMAGE.format(project=project),
        command=["python", "rjld_multilabel_predict.py"],
        args=[
            "--project", project, "--bq_dataset", bq_dataset,
            "--model_gcs_dir", model_gcs_dir, "--model_version", model_version,
        ],
    )


@dsl.container_component
def cooccurrence_op(project: str, bq_dataset: str, model_version: str, bucket: str):
    return dsl.ContainerSpec(
        image=SCORING_IMAGE.format(project=project),
        command=["python", "rjld_cooccurrence.py"],
        args=[
            "--project", project, "--bq_dataset", bq_dataset,
            "--model_version", model_version, "--bucket", bucket,
        ],
    )


@dsl.container_component
def rebuild_dashboard_op(project: str, bq_dataset: str, bucket: str):
    return dsl.ContainerSpec(
        image=DASHBOARD_IMAGE.format(project=project),
        command=["python", "-c",
                 "import sys; "
                 "from dashboard_builder import load_dashboard_data, build_and_upload_dashboard; "
                 "proj = sys.argv[1]; ds = sys.argv[2]; bkt = sys.argv[3]; "
                 "df, net = load_dashboard_data(project_id=proj, dataset=ds, bucket=bkt); "
                 "print(build_and_upload_dashboard(df, project_id=proj, bucket=bkt, network_json=net))"],
        args=[project, bq_dataset, bucket],
    )


@dsl.pipeline(name="rjld-aim2-mlops", description="RJLD Aim 2 multi-label thematic classification MLOps pipeline")
def rjld_aim2_pipeline(
    project: str,
    region: str = "us-east1",
    bq_dataset: str = "rjld",
    bucket: str = "",
    model_name: str = "roberta-base",
    epochs: int = 4,
    output_gcs_dir: str = "",
    model_version: str = "",
    n_per_label: int = DEFAULT_ANNOTATION_BATCH_SIZE,
):
    export_task = export_annotation_batch_op(
        bucket=bucket,  # Pass the pipeline parameter here explicitly
        project=project,
        bq_dataset=bq_dataset,
        n_per_label=n_per_label,
    )

    trained = train_op(
        project=project, region=region, bq_dataset=bq_dataset, model_name=model_name,
        epochs=epochs, output_gcs_dir=output_gcs_dir, experiment="rjld-aim2-multilabel",
    ).after(export_task)

    gate = evaluate_gate_op(model_gcs_dir=output_gcs_dir, min_f1_macro=MIN_F1_TO_REGISTER).after(trained)

    with dsl.If(gate.output == True):  # noqa: E712
        predicted = batch_predict_op(
            project=project, bq_dataset=bq_dataset,
            model_gcs_dir=output_gcs_dir, model_version=model_version,
        )
        cooc = cooccurrence_op(
            project=project, bq_dataset=bq_dataset,
            model_version=model_version, bucket=bucket,
        ).after(predicted)
        rebuild_dashboard_op(project=project, bq_dataset=bq_dataset, bucket=bucket).after(cooc)


def compile_pipeline(output_path: str = "rjld_aim2_pipeline.json") -> str:
    compiler.Compiler().compile(pipeline_func=rjld_aim2_pipeline, package_path=output_path)
    logger.info("Compiled pipeline spec to %s", output_path)
    return output_path


def submit_pipeline(project: str, region: str, pipeline_root: str,
                     spec_path: str, parameter_values: dict,
                     schedule: str | None = None):
    from google.cloud import aiplatform

    aiplatform.init(project=project, location=region)
    job = aiplatform.PipelineJob(
        display_name="rjld-aim2-mlops",
        template_path=spec_path,
        pipeline_root=pipeline_root,
        parameter_values=parameter_values,
    )

    if schedule:
        # Recurring run, e.g. monthly retraining as annotation_gold grows.
        pipeline_job_schedule = aiplatform.PipelineJobSchedule(pipeline_job=job, display_name="rjld-aim2-monthly")
        pipeline_job_schedule.create(cron=schedule, max_concurrent_run_count=1)
        logger.info("Created recurring schedule '%s' for the Aim 2 pipeline.", schedule)
    else:
        job.submit(
            service_account="rjld-sa@rjld-gcp.iam.gserviceaccount.com"
        )
        logger.info("Submitted pipeline job: %s", job.resource_name)


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--project", required=True)
    p.add_argument("--region", default="us-east1")
    p.add_argument("--bq_dataset", default="rjld")
    p.add_argument("--bucket", default=None)
    p.add_argument("--pipeline_root", required=True)
    p.add_argument("--model_name", default="roberta-base")
    p.add_argument("--epochs", type=int, default=4)
    p.add_argument("--n_per_label", type=int, default=DEFAULT_ANNOTATION_BATCH_SIZE)
    p.add_argument("--schedule", default=None, help='Cron string, e.g. "0 5 1 * *" for monthly.')
    p.add_argument("--submit", action="store_true")
    return p.parse_args()


if __name__ == "__main__":
    import os
    from datetime import datetime, timezone

    logging.basicConfig(level=logging.INFO)
    args = parse_args()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    spec_path = compile_pipeline()

    if args.submit:
        bucket = args.bucket or os.environ.get("GCS_BUCKET")
        submit_pipeline(
            project=args.project, region=args.region, pipeline_root=args.pipeline_root,
            spec_path=spec_path, schedule=args.schedule,
            parameter_values={
                "project": args.project, "region": args.region, "bq_dataset": args.bq_dataset,
                "bucket": bucket, "model_name": args.model_name, "epochs": args.epochs,
                "output_gcs_dir": f"gs://{bucket}/rjld/models/run_{run_id}",
                "model_version": f"run_{run_id}", "n_per_label": args.n_per_label,
            },
        )
