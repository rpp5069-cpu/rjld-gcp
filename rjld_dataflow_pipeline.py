"""
rjld_dataflow_pipeline.py
----------------------------
The RJLD batch-and-streaming ingestion pipeline, both modes in one Apache
Beam program run on Dataflow. This file (plus Cloud Scheduler + Pub/Sub) is
what replaces the old "run cells in Phase3_ONET_and_Dashboard_GCP.ipynb by
hand" workflow — nothing here is interactive.

  --mode=streaming   Pub/Sub (rjld-postings-raw-sub) → parse → dead-letter on
                      failure → per-element O*NET enrichment
                      (enrich_record_streaming) → two BigQuery sinks:
                      `job_postings` (raw) and `job_postings_enriched`
                      (onet_* scores; competency_tier left NULL — see
                      rjld_onet_utils.py). Runs continuously; Dataflow keeps
                      the job alive until explicitly drained/cancelled.

  --mode=batch        BigQuery (`job_postings`) → collect to a DataFrame →
                      full dataset-relative re-enrichment
                      (enrich_records_batch, which assigns competency_tier
                      using real tertile cutoffs) → WRITE_TRUNCATE back to
                      `job_postings_enriched`. Triggered nightly by Cloud
                      Scheduler (via a Dataflow Flex Template) and also used
                      for historical backfill or whenever the O*NET taxonomy
                      changes.

Usage:
    # Streaming (always-on)
    python rjld_dataflow_pipeline.py --mode=streaming \\
        --project=YOUR_PROJECT_ID --region=us-east1 --runner=DataflowRunner \\
        --temp_location=gs://YOUR_BUCKET/dataflow/temp \\
        --staging_location=gs://YOUR_BUCKET/dataflow/staging \\
        --subscription=projects/YOUR_PROJECT_ID/subscriptions/rjld-postings-raw-sub \\
        --bq_dataset=rjld --streaming

    # Batch re-enrichment
    python rjld_dataflow_pipeline.py --mode=batch \\
        --project=YOUR_PROJECT_ID --region=us-east1 --runner=DataflowRunner \\
        --temp_location=gs://YOUR_BUCKET/dataflow/temp \\
        --staging_location=gs://YOUR_BUCKET/dataflow/staging \\
        --bq_dataset=rjld

    # Local dry run (DirectRunner), either mode, for testing without Dataflow
    python rjld_dataflow_pipeline.py --mode=batch --runner=DirectRunner --bq_dataset=rjld
"""

import json
import math
import logging
import argparse

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions, GoogleCloudOptions

logger = logging.getLogger(__name__)

RAW_TABLE_SCHEMA = (
    "dedup_key:STRING,title:STRING,organization:STRING,department:STRING,"
    "location:STRING,salary_min:FLOAT64,salary_max:FLOAT64,salary_raw:STRING,"
    "open_date:STRING,close_date:STRING,url:STRING,description_snippet:STRING,"
    "query_keyword:STRING,query_series:STRING,source:STRING,platform:STRING,"
    "relevance_score:FLOAT64,retrieval_timestamp:STRING"
)

ENRICHED_TABLE_SCHEMA = RAW_TABLE_SCHEMA + (
    ",onet_basic_skills:FLOAT64,onet_social_skills:FLOAT64,"
    "onet_technical_skills:FLOAT64,onet_complex_problem_solving_skills:FLOAT64,"
    "onet_systems_skills:FLOAT64,onet_resource_management_skills:FLOAT64,"
    "onet_matched_skills:STRING,competency_tier:STRING"
)


def sanitize_row(row):
    """Replaces NaN and Infinite float values with None for JSON/BigQuery compliance."""
    return {
        k: (None if isinstance(v, float) and (math.isnan(v) or math.isinf(v)) else v)
        for k, v in row.items()
    }


# ---------------------------------------------------------------------------
# Streaming-mode DoFns
# ---------------------------------------------------------------------------

class ParsePubSubMessage(beam.DoFn):
    """
    Decode + validate a Pub/Sub message. Malformed JSON or a record missing
    `title` is routed to a tagged 'dead_letter' output instead of raising —
    a single bad message must not stall the streaming job.
    """
    OUTPUT_DEAD_LETTER = "dead_letter"

    def process(self, element: bytes):
        try:
            from rjld_api_collectors import make_dedup_key
            record = json.loads(element.decode("utf-8"))
            if not record.get("title"):
                raise ValueError("missing required field 'title'")
            if not record.get("dedup_key"):
                record["dedup_key"] = make_dedup_key(record)
            yield record
        except Exception as exc:  # noqa: BLE001
            logger.warning("Dead-lettering malformed message: %s", exc)
            yield beam.pvalue.TaggedOutput(
                self.OUTPUT_DEAD_LETTER,
                json.dumps({"error": str(exc), "raw": element.decode("utf-8", "replace")}),
            )


class EnrichStreaming(beam.DoFn):
    def process(self, record: dict):
        from rjld_onet_utils import enrich_record_streaming
        yield enrich_record_streaming(record)


def _raw_fields(record: dict) -> dict:
    """Project a record down to the raw job_postings column set."""
    return {k: record.get(k) for k in RAW_TABLE_SCHEMA.split(",")
            for k in [k.split(":")[0]]}


# ---------------------------------------------------------------------------
# Pipeline builders
# ---------------------------------------------------------------------------

def build_streaming_pipeline(pipeline: beam.Pipeline, subscription: str,
                              project: str, dataset: str,
                              dlq_topic: str | None = None) -> None:
    parsed = (
        pipeline
        | "ReadFromPubSub" >> beam.io.ReadFromPubSub(subscription=subscription)
        | "ParseMessage" >> beam.ParDo(ParsePubSubMessage()).with_outputs(
            ParsePubSubMessage.OUTPUT_DEAD_LETTER, main="ok"
        )
    )
    ok_records, dead_letters = parsed.ok, parsed[ParsePubSubMessage.OUTPUT_DEAD_LETTER]

    if dlq_topic:
        (
            dead_letters
            | "EncodeDeadLetter" >> beam.Map(lambda s: s.encode("utf-8"))
            | "WriteDeadLetters" >> beam.io.WriteToPubSub(topic=dlq_topic)
        )

    enriched = ok_records | "EnrichStreaming" >> beam.ParDo(EnrichStreaming())

    (
        ok_records
        | "ProjectRawFields" >> beam.Map(_raw_fields)
        | "SanitizeRaw" >> beam.Map(sanitize_row)
        | "WriteRaw" >> beam.io.WriteToBigQuery(
            table=f"{project}:{dataset}.job_postings",
            schema=RAW_TABLE_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        )
    )
    (
        enriched
        | "WriteEnriched" >> beam.io.WriteToBigQuery(
            table=f"{project}:{dataset}.job_postings_enriched",
            schema=ENRICHED_TABLE_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        )
    )


def build_batch_pipeline(pipeline: beam.Pipeline, project: str, dataset: str) -> None:
    """
    Full re-enrichment: read every row of job_postings, recompute O*NET
    scores AND dataset-relative competency_tier over the whole corpus, and
    truncate-replace job_postings_enriched. See enrich_records_batch()'s
    docstring for the in-memory-pandas tradeoff this makes.
    """
    from rjld_onet_utils import enrich_records_batch
    (
        pipeline
        | "ReadRaw" >> beam.io.ReadFromBigQuery(
            query=f"SELECT * FROM `{project}.{dataset}.job_postings`",
            use_standard_sql=True,
        )
        | "ToList" >> beam.combiners.ToList()
        | "EnrichBatch" >> beam.FlatMap(enrich_records_batch)
        | "SanitizeBatch" >> beam.Map(sanitize_row)
        | "WriteEnriched" >> beam.io.WriteToBigQuery(
            table=f"{project}:{dataset}.job_postings_enriched",
            schema=ENRICHED_TABLE_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        )
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["streaming", "batch"], required=True)
    parser.add_argument("--subscription", help="Full Pub/Sub subscription path (streaming mode)")
    parser.add_argument("--bq_dataset", default="rjld")
    parser.add_argument("--project", help="GCP Project ID")
    parser.add_argument("--region", default="us-east1")
    parser.add_argument("--gcs_bucket", help="GCS bucket name for temp/staging")
    parser.add_argument("--dlq_topic", help="Full Pub/Sub dead-letter topic path (streaming mode)")
    known_args, pipeline_args = parser.parse_known_args()

    options = PipelineOptions([
        '--runner=DataflowRunner',
        f'--project={known_args.project}',
        f'--region={known_args.region}',
        f'--temp_location=gs://{known_args.gcs_bucket}/dataflow/temp',
        f'--staging_location=gs://{known_args.gcs_bucket}/dataflow/staging'
    ] + pipeline_args, save_main_session=True)

    options.view_as(StandardOptions).streaming = (known_args.mode == "streaming")
    google_cloud_options = options.view_as(GoogleCloudOptions)
    google_cloud_options.service_account_email = 'rjld-sa@rjld-gcp.iam.gserviceaccount.com'
    project = known_args.project

    if known_args.mode == "streaming" and not known_args.subscription:
        parser.error("--subscription is required for --mode=streaming")

    with beam.Pipeline(options=options) as p:
        if known_args.mode == "streaming":
            build_streaming_pipeline(
                p, subscription=known_args.subscription, project=project,
                dataset=known_args.bq_dataset, dlq_topic=known_args.dlq_topic,
            )
        else:
            build_batch_pipeline(p, project=project, dataset=known_args.bq_dataset)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
