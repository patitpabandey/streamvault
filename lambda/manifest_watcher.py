"""

manifest_watcher.py — StreamVault manifest-watcher Lambda (README Section 4.2/4.3)

Trigger:
    S3 :ObjectCreated:* event on s3://streamvault-lake-prod/*/manifest.json
    (S3 bucket notification configured to filter suffix="manifest.json";
    infrastructure-as-code for the notification/trigger lives outside this
    file — this module only implements the handler).

Contract:
    The manifest is written LAST by the source system, after all data-*.avro
    files for a batch have landed (Section 4.1/4.2) — it is the batch-open
    commit signal. This handler:
      1. Fetches the manifest object from S3 (bucket/key from the event).
      2. Parses + validates the required manifest fields.
      3. Publishes the manifest payload (as-is, plus a receipt timestamp) to
         the shared Kafka control topic `streamvault.batch.manifest`
         (Section 5.1: 12 partitions, RF 3, 7d retention), keyed by
         pipeline_id so all manifests for a pipeline land on the same
         partition in order.
      4. The Topic Monitor's ManifestConsumer reads this topic and inserts
         MONITOR.BATCH_MANIFEST rows with STATUS=PENDING/expected_count —
         see topic-monitor/.../manifest/ManifestConsumer (owned by another
         agent; not read by this file, only relied upon as the contract).

Required manifest fields (Section 4.2):
    pipeline_id, source_batch_id, expected_count, batch_open_ts,
    batch_close_ts, schema_version, source_system

Error handling (deliberate — do NOT relax):
    A lost/unpublished manifest event means a batch can never reach
    BALANCED/PUBLISHED status (Section 11) — it would sit as PENDING
    forever and silently violate the "no missing records" hard constraint
    (Section 1.1). Therefore:
      * Malformed JSON, missing required fields, or a Kafka publish failure
        are all logged at ERROR and then RE-RAISED.
      * Lambda's own retry policy + configured DLQ (on the Lambda's event
        source mapping / destination config, set at infra level — NOT in
        this file) is what actually recovers from a transient failure.
      * We never swallow an exception here "to keep the Lambda green" —
        that would be exactly how a batch goes missing silently.

Environment variables (no secrets hardcoded — Section 12.2):
    KAFKA_BOOTSTRAP_SERVERS   comma-separated broker list (required)
    KAFKA_SECURITY_PROTOCOL   defaults to "SSL" (mTLS, Section 5.2)
    KAFKA_SSL_CAFILE          path to CA cert (mounted via Lambda layer /
                              EFS, e.g. /opt/certs/ca.pem)
    KAFKA_SSL_CERTFILE        path to client cert (mTLS)
    KAFKA_SSL_KEYFILE         path to client private key (mTLS)
    KAFKA_SSL_KEY_PASSWORD    optional passphrase for the client key —
                              should itself be a Secrets Manager ARN
                              resolved at deploy time into the Lambda's
                              env, never a literal secret in source/config
    MANIFEST_TOPIC            defaults to "streamvault.batch.manifest"
    KAFKA_PRODUCER_TIMEOUT_MS defaults to "30000" (Section 3.1
                              producer_timeout_ms default)

Dependencies (see requirements.txt alongside this file):
    confluent-kafka  (Confluent's librdkafka-based client; chosen over
                      kafka-python for native mTLS support and the same
                      producer semantics — acks=all, idempotence — used by
                      the Preprocessor, Section 7.2)
    boto3            (present in the Lambda runtime by default; used only
                      to fetch the manifest object from S3)
"""

import json
import logging
import os
from typing import Any, Dict

import boto3
from confluent_kafka import Producer

logger = logging.getLogger("streamvault.manifest_watcher")
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

REQUIRED_MANIFEST_FIELDS = (
    "pipeline_id",
    "source_batch_id",
    "expected_count",
    "batch_open_ts",
    "batch_close_ts",
    "schema_version",
    "source_system",
)

MANIFEST_TOPIC = os.environ.get("MANIFEST_TOPIC", "streamvault.batch.manifest")

_s3_client = None
_producer = None


class ManifestValidationError(ValueError):
    """Raised when a manifest.json object is missing required fields or is
    not valid JSON. Deliberately a subclass of ValueError so callers/tests
    can catch validation failures distinctly from transport failures."""


def _get_s3_client():
    global _s3_client
    if _s3_client is None:
        _s3_client = boto3.client("s3")
    return _s3_client


def _build_producer_config() -> Dict[str, Any]:
    """Build librdkafka producer config strictly from environment variables /
    Lambda-layer-mounted files. Nothing here is ever a literal secret —
    mTLS cert/key paths point at files provisioned by the Lambda layer or
    EFS mount, and any passphrase is expected to already be resolved into
    the environment by the deployment pipeline via Secrets Manager."""
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap:
        raise RuntimeError(
            "KAFKA_BOOTSTRAP_SERVERS is not set — refusing to start producer "
            "without explicit broker configuration."
        )

    config: Dict[str, Any] = {
        "bootstrap.servers": bootstrap,
        "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "SSL"),
        # acks=all + idempotence mirrors the Preprocessor's non-negotiable
        # producer settings (Section 7.2) — the manifest is a control-plane
        # message and must not be silently lost either.
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": int(
            os.environ.get("KAFKA_PRODUCER_TIMEOUT_MS", "30000")
        ),
    }

    ssl_cafile = os.environ.get("KAFKA_SSL_CAFILE")
    ssl_certfile = os.environ.get("KAFKA_SSL_CERTFILE")
    ssl_keyfile = os.environ.get("KAFKA_SSL_KEYFILE")
    ssl_key_password = os.environ.get("KAFKA_SSL_KEY_PASSWORD")

    if ssl_cafile:
        config["ssl.ca.location"] = ssl_cafile
    if ssl_certfile:
        config["ssl.certificate.location"] = ssl_certfile
    if ssl_keyfile:
        config["ssl.key.location"] = ssl_keyfile
    if ssl_key_password:
        config["ssl.key.password"] = ssl_key_password

    return config


def _get_producer() -> Producer:
    global _producer
    if _producer is None:
        _producer = Producer(_build_producer_config())
    return _producer


def _fetch_manifest(bucket: str, key: str) -> Dict[str, Any]:
    """Fetch and parse the manifest.json object. Raises ManifestValidationError
    on malformed JSON or missing required fields — never returns a partial
    manifest."""
    s3 = _get_s3_client()
    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        raw = obj["Body"].read()
    except Exception:
        logger.error(
            "Failed to fetch manifest object s3://%s/%s", bucket, key, exc_info=True
        )
        raise

    try:
        manifest = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        logger.error(
            "Manifest s3://%s/%s is not valid JSON: %s", bucket, key, exc
        )
        raise ManifestValidationError(
            f"Malformed manifest JSON at s3://{bucket}/{key}"
        ) from exc

    missing = [f for f in REQUIRED_MANIFEST_FIELDS if f not in manifest]
    if missing:
        logger.error(
            "Manifest s3://%s/%s missing required fields: %s (got keys: %s)",
            bucket,
            key,
            missing,
            list(manifest.keys()),
        )
        raise ManifestValidationError(
            f"Manifest at s3://{bucket}/{key} missing required fields: {missing}"
        )

    return manifest


def _delivery_callback(err, msg):
    # librdkafka calls this asynchronously from producer.poll()/flush();
    # a delivery failure here must fail the whole invocation (see
    # _publish_manifest) — logged here for correlation, re-raised by the
    # caller after flush() reports outstanding failures.
    if err is not None:
        logger.error(
            "Kafka delivery failed for manifest topic=%s partition=%s: %s",
            msg.topic() if msg else MANIFEST_TOPIC,
            msg.partition() if msg else "?",
            err,
        )


def _publish_manifest(manifest: Dict[str, Any]) -> None:
    producer = _get_producer()
    payload = dict(manifest)  # shallow copy; never mutate the parsed manifest in place
    key = manifest["pipeline_id"].encode("utf-8")
    value = json.dumps(payload).encode("utf-8")

    delivery_failures = []

    def _cb(err, msg):
        _delivery_callback(err, msg)
        if err is not None:
            delivery_failures.append(err)

    producer.produce(topic=MANIFEST_TOPIC, key=key, value=value, on_delivery=_cb)
    # poll(0) drains any prior delivery callbacks without blocking; flush()
    # below blocks until this record (and anything else queued) is either
    # acked or times out (message.timeout.ms), guaranteeing we know the
    # outcome before the Lambda invocation returns.
    producer.poll(0)
    outstanding = producer.flush(timeout=int(
        os.environ.get("KAFKA_PRODUCER_TIMEOUT_MS", "30000")
    ) / 1000.0)

    if outstanding > 0:
        raise RuntimeError(
            f"Kafka producer flush timed out with {outstanding} message(s) "
            f"still undelivered for pipeline_id={manifest.get('pipeline_id')} "
            f"source_batch_id={manifest.get('source_batch_id')}"
        )
    if delivery_failures:
        raise RuntimeError(
            f"Kafka delivery failed for manifest pipeline_id="
            f"{manifest.get('pipeline_id')} source_batch_id="
            f"{manifest.get('source_batch_id')}: {delivery_failures}"
        )


def handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """Lambda entrypoint. `event` is a standard S3 event notification
    (event["Records"][*]["s3"]["bucket"]["name"] / ["object"]["key"]).

    Processes every record in the event (S3 can batch multiple PUTs into one
    invocation). Any single failure aborts the whole invocation (raises) so
    Lambda's retry/DLQ machinery re-drives the entire batch — we intentionally
    do not partially succeed-and-swallow, since a partially processed batch of
    manifest events is exactly the "lost event" scenario we must avoid.
    """
    records = event.get("Records", [])
    if not records:
        logger.warning("Invocation with no S3 Records in event: %s", event)
        return {"processed": 0}

    processed = 0
    for record in records:
        try:
            s3_info = record["s3"]
            bucket = s3_info["bucket"]["name"]
            # S3 event keys are URL-encoded (e.g. spaces as '+'); manifest
            # keys are plain ASCII paths in practice but decode defensively.
            key = s3_info["object"]["key"].replace("+", " ")
            import urllib.parse

            key = urllib.parse.unquote(key)
        except KeyError:
            logger.error("Malformed S3 event record, missing bucket/key: %s", record)
            raise

        if not key.endswith("manifest.json"):
            # Defensive guard in case the S3 notification filter is ever
            # widened; we only ever act on manifest.json objects.
            logger.info("Ignoring non-manifest key: s3://%s/%s", bucket, key)
            continue

        logger.info("Processing manifest s3://%s/%s", bucket, key)
        manifest = _fetch_manifest(bucket, key)

        logger.info(
            "Publishing manifest pipeline_id=%s source_batch_id=%s "
            "expected_count=%s schema_version=%s source_system=%s to topic=%s",
            manifest["pipeline_id"],
            manifest["source_batch_id"],
            manifest["expected_count"],
            manifest["schema_version"],
            manifest["source_system"],
            MANIFEST_TOPIC,
        )
        _publish_manifest(manifest)
        processed += 1

    logger.info("Successfully processed %d manifest event(s)", processed)
    return {"processed": processed}
