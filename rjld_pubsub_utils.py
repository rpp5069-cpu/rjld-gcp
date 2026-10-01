"""
rjld_pubsub_utils.py
----------------------
Thin Pub/Sub helpers shared by the batch collector (publisher) and the
Dataflow streaming pipeline (subscriber, via Beam's own PubSub connector —
this module is only used for the publish side and for one-off admin/test
pulls, not inside the Beam DAG itself).

Environment variables expected:
    GCP_PROJECT     – project ID
    PUBSUB_TOPIC    – topic name (not full path), e.g. "rjld-postings-raw"
"""

import os
import json
import logging

logger = logging.getLogger(__name__)


def _topic_path(project_id: str | None, topic: str | None) -> tuple[str, str]:
    from google.cloud import pubsub_v1

    project_id = project_id or os.environ["GCP_PROJECT"]
    topic = topic or os.environ.get("PUBSUB_TOPIC", "rjld-postings-raw")
    publisher = pubsub_v1.PublisherClient()
    return publisher, publisher.topic_path(project_id, topic)


def publish_records(
    records: list[dict],
    project_id: str | None = None,
    topic: str | None = None,
    ordering_key_field: str | None = None,
) -> int:
    """
    Publish each record in `records` as its own Pub/Sub message (JSON-encoded
    UTF-8 bytes) to `topic`. Returns the number of publish calls that
    succeeded.

    One message per posting (rather than one message per batch) keeps the
    streaming Dataflow job's per-element processing simple and lets Pub/Sub's
    own retry/dead-letter machinery apply at posting granularity — a single
    malformed record can land in the dead-letter topic without blocking the
    rest of the batch.
    """
    if not records:
        return 0

    publisher, topic_path = _topic_path(project_id, topic)
    futures = []
    for r in records:
        data = json.dumps(r, default=str).encode("utf-8")
        kwargs = {}
        if ordering_key_field and r.get(ordering_key_field):
            kwargs["ordering_key"] = str(r[ordering_key_field])
        futures.append(publisher.publish(topic_path, data, **kwargs))

    published = 0
    for f in futures:
        try:
            f.result(timeout=30)
            published += 1
        except Exception as exc:  # noqa: BLE001
            logger.error("Pub/Sub publish failed: %s", exc)

    logger.info("Published %d/%d records to %s", published, len(records), topic_path)
    return published


def ensure_topic_and_dlq(
    project_id: str | None = None,
    topic: str | None = None,
    dlq_topic: str | None = None,
) -> None:
    """
    Idempotent creation of the main topic and its dead-letter topic. Safe to
    call on every collector run; a no-op if both already exist. Subscriptions
    (including the dead-letter policy binding) are created once by
    rjld_gcp_setup.sh, not here, since subscription creation is an
    infrastructure-provisioning concern rather than a runtime one.
    """
    from google.cloud import pubsub_v1
    from google.api_core.exceptions import AlreadyExists

    project_id = project_id or os.environ["GCP_PROJECT"]
    topic = topic or os.environ.get("PUBSUB_TOPIC", "rjld-postings-raw")
    dlq_topic = dlq_topic or f"{topic}-dlq"

    publisher = pubsub_v1.PublisherClient()
    for t in (topic, dlq_topic):
        try:
            publisher.create_topic(name=publisher.topic_path(project_id, t))
            logger.info("Created Pub/Sub topic %s", t)
        except AlreadyExists:
            pass
