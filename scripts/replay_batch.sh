#!/usr/bin/env bash
#
#
# scripts/replay_batch.sh — offset-targeted replay for a MISSING batch
# (README Section 11, "Pass 2 offset-coverage check").
#
# WHAT THIS IS FOR
#   The Topic Monitor's ReconciliationService (topic-monitor/, owned by
#   another agent — its own code comments are the authoritative contract for
#   exactly how it computes this) runs a Pass 2 offset-coverage check on any
#   batch stuck at STATUS=MISSING: it walks every (partition, offset) that
#   was produced to the SOURCE topic for that source_batch_id and checks
#   whether that exact (partition, offset) pair shows up in the envelope
#   headers of either the VALID topic or the REJECT topic (Section 6.2/6.3 —
#   source_partition/source_offset are written as headers specifically so
#   this check never needs to deserialize Avro). Any source offset NOT
#   covered by valid ∪ reject is a genuinely dropped record — the "no
#   missing records" hard red line (Section 1.1) — and is what this script
#   replays.
#
# WHY ONLY THESE OFFSETS, NEVER THE WHOLE TOPIC
#   A full topic replay would re-feed every record that already made it to
#   valid/reject too, double-counting them (Silver's idempotency filter on
#   (source_partition, source_offset), Section 9.3, would absorb an exact
#   replay of the SAME offset — but a full replay here instead RE-PRODUCES
#   every record as a brand-new message with a brand-new offset, which
#   Silver would NOT recognize as a duplicate, since replayed records
#   inherit a *new* Kafka offset when they're re-produced). Replaying only
#   the confirmed-missing offsets keeps the blast radius to exactly the
#   gap, which is the entire point of doing Pass 2 offset-level analysis
#   instead of a blunt "reprocess the batch" button.
#
# HOW THE REPLAY WORKS (seek -> read -> re-produce round trip)
#   Kafka does not let you "re-deliver" an existing offset to consumers that
#   already moved past it, and a replayed record cannot be written back at
#   its OLD offset (offsets are monotonic and immutable once assigned). So:
#     1. For each missing (partition, offset), seek a plain consumer to that
#        exact offset on the SOURCE topic and read exactly that one record.
#     2. Verify its pipeline_id/source_batch_id headers match what was
#        asked for (safety check against operator typos in the offset list).
#     3. Re-produce the SAME key/value/headers back onto the SOURCE topic.
#        It lands at a brand-new offset; the Preprocessor consumes it like
#        any other record, validates it, and routes it to valid or reject —
#        this time (assuming the transient/operational cause of the
#        original drop is no longer present) filling the coverage gap.
#     4. A `streamvault.replay.*` audit header is attached (original
#        partition/offset/batch + replay timestamp) so anyone looking at
#        the source topic later can tell a record is a replay.
#   This is intentionally a manual, human-invoked round trip via a small
#   inline Python snippet (confluent-kafka) — NOT a new always-on service —
#   per the instruction that this is an ops runbook script, not production
#   code.
#
# USAGE
#   ./replay_batch.sh PIPELINE_ID SOURCE_BATCH_ID PARTITION:OFFSETS [PARTITION:OFFSETS ...]
#
#   PARTITION:OFFSETS is one partition number followed by a comma-separated
#   list of offsets and/or inclusive offset ranges ("lo-hi"), e.g.:
#     3:1024,1025,1030-1032        (partition 3, offsets 1024,1025,1030,1031,1032)
#     7:55                         (partition 7, offset 55)
#
#   Example — replay the exact 4 offsets Pass 2 reported missing for
#   PIPE_CUSTODY_POS_001 / BATCH_20260707_001:
#     ./replay_batch.sh PIPE_CUSTODY_POS_001 BATCH_20260707_001 "3:1024,1025,1030-1032" "7:55"
#
# REQUIRED ENVIRONMENT VARIABLES (no secrets inline — Section 12.2)
#   KAFKA_BOOTSTRAP_SERVERS   broker list
#   KAFKA_SSL_CAFILE / KAFKA_SSL_CERTFILE / KAFKA_SSL_KEYFILE
#                             mTLS client cert paths (Section 5.2)
#   SOURCE_TOPIC              source topic name. If unset, this script looks
#                             it up from CONFIG.PIPELINE_CONFIG via snowsql
#                             (requires SNOWFLAKE_ACCOUNT/SNOWFLAKE_USER/
#                             SNOWFLAKE_PRIVATE_KEY_SECRET_ARN/AWS_REGION) —
#                             set SOURCE_TOPIC directly to skip that lookup
#                             for a fast manual incident-response run.
#   REPLAY_CONSUMER_GROUP     defaults to "streamvault-replay-adhoc-<pid>"
#                             (a throwaway group — this script always seeks
#                             explicitly, it never relies on committed
#                             offsets, so group choice does not matter beyond
#                             not colliding with a real consumer group)
#
# Fails fast (set -euo pipefail): a replay tool that "mostly worked" and
# silently skipped an offset is worse than useless for a hard-red-line
# missing-records incident — it must be all-or-loud-failure.

set -euo pipefail

# ---------------------------------------------------------------------------
# Args
# ---------------------------------------------------------------------------

if [[ $# -lt 3 ]]; then
  echo "Usage: $0 PIPELINE_ID SOURCE_BATCH_ID PARTITION:OFFSETS [PARTITION:OFFSETS ...]" >&2
  echo "  e.g.: $0 PIPE_CUSTODY_POS_001 BATCH_20260707_001 \"3:1024,1025,1030-1032\" \"7:55\"" >&2
  exit 1
fi

PIPELINE_ID="$1"; shift
SOURCE_BATCH_ID="$1"; shift
OFFSET_SPECS=("$@")

: "${KAFKA_BOOTSTRAP_SERVERS:?KAFKA_BOOTSTRAP_SERVERS is required}"
REPLAY_CONSUMER_GROUP="${REPLAY_CONSUMER_GROUP:-streamvault-replay-adhoc-$$}"

echo "=============================================================="
echo "StreamVault replay_batch.sh"
echo "  pipeline_id=${PIPELINE_ID}"
echo "  source_batch_id=${SOURCE_BATCH_ID}"
echo "=============================================================="

# ---------------------------------------------------------------------------
# Resolve SOURCE_TOPIC
# ---------------------------------------------------------------------------

if [[ -z "${SOURCE_TOPIC:-}" ]]; then
  echo "SOURCE_TOPIC not set — looking it up from CONFIG.PIPELINE_CONFIG"
  : "${SNOWFLAKE_ACCOUNT:?SNOWFLAKE_ACCOUNT is required when SOURCE_TOPIC is not set}"
  : "${SNOWFLAKE_USER:?SNOWFLAKE_USER is required when SOURCE_TOPIC is not set}"
  : "${SNOWFLAKE_PRIVATE_KEY_SECRET_ARN:?SNOWFLAKE_PRIVATE_KEY_SECRET_ARN is required when SOURCE_TOPIC is not set}"
  : "${AWS_REGION:?AWS_REGION is required when SOURCE_TOPIC is not set}"

  SF_KEY_TMP="$(mktemp)"
  chmod 600 "${SF_KEY_TMP}"
  trap 'rm -f "${SF_KEY_TMP}"' EXIT
  aws secretsmanager get-secret-value \
    --region "${AWS_REGION}" \
    --secret-id "${SNOWFLAKE_PRIVATE_KEY_SECRET_ARN}" \
    --query 'SecretString' --output text > "${SF_KEY_TMP}"

  SOURCE_TOPIC="$(snowsql \
    --accountname "${SNOWFLAKE_ACCOUNT}" \
    --username "${SNOWFLAKE_USER}" \
    --rolename "${SNOWFLAKE_ROLE:-}" \
    --warehouse "${SNOWFLAKE_WAREHOUSE:-}" \
    --dbname "${SNOWFLAKE_DATABASE:-STREAMVAULT}" \
    --schemaname CONFIG \
    --private-key-path "${SF_KEY_TMP}" \
    -o output_format=plain -o header=false -o timing=false -o friendly=false \
    -q "SELECT SOURCE_TOPIC FROM CONFIG.PIPELINE_CONFIG WHERE PIPELINE_ID='${PIPELINE_ID}';" \
    | tr -d '\r' | sed '/^\s*$/d' | head -n1)"

  if [[ -z "${SOURCE_TOPIC}" || "${SOURCE_TOPIC}" == "NULL" ]]; then
    echo "ERROR: could not resolve source_topic for pipeline_id=${PIPELINE_ID}" >&2
    exit 1
  fi
fi

echo "source_topic=${SOURCE_TOPIC}"

# ---------------------------------------------------------------------------
# Expand PARTITION:OFFSETS args into a flat "partition,offset" list
# ---------------------------------------------------------------------------

PAIRS_FILE="$(mktemp)"
trap 'rm -f "${PAIRS_FILE}" "${SF_KEY_TMP:-}"' EXIT

for spec in "${OFFSET_SPECS[@]}"; do
  partition="${spec%%:*}"
  offsets_part="${spec#*:}"
  if [[ "${partition}" == "${spec}" || -z "${offsets_part}" ]]; then
    echo "ERROR: malformed offset spec '${spec}' — expected PARTITION:OFFSETS (e.g. 3:1024,1030-1032)" >&2
    exit 1
  fi
  IFS=',' read -ra tokens <<< "${offsets_part}"
  for tok in "${tokens[@]}"; do
    if [[ "${tok}" == *-* ]]; then
      lo="${tok%%-*}"; hi="${tok#*-}"
      if ! [[ "${lo}" =~ ^[0-9]+$ && "${hi}" =~ ^[0-9]+$ && "${lo}" -le "${hi}" ]]; then
        echo "ERROR: malformed offset range '${tok}' in spec '${spec}'" >&2
        exit 1
      fi
      for ((o=lo; o<=hi; o++)); do
        echo "${partition},${o}" >> "${PAIRS_FILE}"
      done
    else
      if ! [[ "${tok}" =~ ^[0-9]+$ ]]; then
        echo "ERROR: malformed offset '${tok}' in spec '${spec}'" >&2
        exit 1
      fi
      echo "${partition},${tok}" >> "${PAIRS_FILE}"
    fi
  done
done

PAIR_COUNT="$(wc -l < "${PAIRS_FILE}" | tr -d ' ')"
echo "Resolved ${PAIR_COUNT} (partition, offset) pair(s) to replay:"
cat "${PAIRS_FILE}"
echo ""
read -r -p "Proceed with replaying these ${PAIR_COUNT} record(s) onto ${SOURCE_TOPIC}? [y/N] " CONFIRM
if [[ "${CONFIRM}" != "y" && "${CONFIRM}" != "Y" ]]; then
  echo "Aborted by operator."
  exit 1
fi

# ---------------------------------------------------------------------------
# Seek -> read -> re-produce, via a small inline Python (confluent-kafka)
# snippet. Kept inline (rather than a separate .py file) so this remains a
# single self-contained ops script per the "pragmatic, not clever" ask —
# the logic itself is a straightforward per-offset round trip.
# ---------------------------------------------------------------------------

log_step_py="$(mktemp --suffix=.py)"
trap 'rm -f "${PAIRS_FILE}" "${SF_KEY_TMP:-}" "${log_step_py}"' EXIT

cat > "${log_step_py}" <<'PYEOF'
import csv
import os
import sys
import time

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

topic = os.environ["SOURCE_TOPIC"]
pipeline_id = os.environ["REPLAY_PIPELINE_ID"]
source_batch_id = os.environ["REPLAY_SOURCE_BATCH_ID"]
pairs_file = os.environ["REPLAY_PAIRS_FILE"]
group_id = os.environ["REPLAY_CONSUMER_GROUP"]

def ssl_config():
    cfg = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "SSL"),
    }
    for env_key, conf_key in (
        ("KAFKA_SSL_CAFILE", "ssl.ca.location"),
        ("KAFKA_SSL_CERTFILE", "ssl.certificate.location"),
        ("KAFKA_SSL_KEYFILE", "ssl.key.location"),
        ("KAFKA_SSL_KEY_PASSWORD", "ssl.key.password"),
    ):
        if os.environ.get(env_key):
            cfg[conf_key] = os.environ[env_key]
    return cfg

with open(pairs_file, newline="") as f:
    pairs = [(int(p), int(o)) for p, o in csv.reader(f) if p != ""]

consumer_conf = ssl_config()
consumer_conf.update({
    "group.id": group_id,
    "enable.auto.commit": False,
    "auto.offset.reset": "none",
})
consumer = Consumer(consumer_conf)

producer_conf = ssl_config()
producer_conf.update({"acks": "all", "enable.idempotence": True})
producer = Producer(producer_conf)

replayed = 0
failures = []

for partition, offset in pairs:
    tp = TopicPartition(topic, partition, offset)
    consumer.assign([tp])
    consumer.seek(tp)

    msg = None
    deadline = time.time() + 30
    while time.time() < deadline:
        m = consumer.poll(2.0)
        if m is None:
            continue
        if m.error():
            raise KafkaException(m.error())
        if m.partition() == partition and m.offset() == offset:
            msg = m
            break
        # Any other offset delivered means the exact one we asked for is
        # gone (e.g. already past retention) — surface loudly, do not guess.
        break

    if msg is None:
        failures.append((partition, offset, "could not read exact offset (retention expired / never produced?)"))
        continue

    headers = msg.headers() or []
    header_map = {k: (v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v) for k, v in headers}

    msg_pipeline_id = header_map.get("pipeline_id")
    msg_batch_id = header_map.get("source_batch_id")
    if msg_pipeline_id and msg_pipeline_id != pipeline_id:
        failures.append((partition, offset, f"pipeline_id header mismatch: expected {pipeline_id}, got {msg_pipeline_id}"))
        continue
    if msg_batch_id and msg_batch_id != source_batch_id:
        failures.append((partition, offset, f"source_batch_id header mismatch: expected {source_batch_id}, got {msg_batch_id}"))
        continue

    replay_headers = list(headers) + [
        ("streamvault.replay.original_partition", str(partition).encode("utf-8")),
        ("streamvault.replay.original_offset", str(offset).encode("utf-8")),
        ("streamvault.replay.source_batch_id", source_batch_id.encode("utf-8")),
        ("streamvault.replay.replayed_at", str(int(time.time() * 1000)).encode("utf-8")),
    ]

    def _on_delivery(err, m, partition=partition, offset=offset):
        if err is not None:
            failures.append((partition, offset, f"produce failed: {err}"))

    producer.produce(
        topic=topic,
        key=msg.key(),
        value=msg.value(),
        headers=replay_headers,
        on_delivery=_on_delivery,
    )
    producer.poll(0)
    replayed += 1
    print(f"  replayed partition={partition} original_offset={offset}")

outstanding = producer.flush(30)
if outstanding > 0:
    failures.append((None, None, f"{outstanding} message(s) still undelivered after flush timeout"))

consumer.close()

print(f"\nReplayed {replayed}/{len(pairs)} record(s) for {pipeline_id}/{source_batch_id} onto {topic}")

if failures:
    print(f"\n{len(failures)} FAILURE(S):", file=sys.stderr)
    for partition, offset, reason in failures:
        print(f"  partition={partition} offset={offset}: {reason}", file=sys.stderr)
    sys.exit(1)
PYEOF

echo ""
echo "Running seek-and-reproduce round trip..."
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS}" \
KAFKA_SECURITY_PROTOCOL="${KAFKA_SECURITY_PROTOCOL:-SSL}" \
KAFKA_SSL_CAFILE="${KAFKA_SSL_CAFILE:-}" \
KAFKA_SSL_CERTFILE="${KAFKA_SSL_CERTFILE:-}" \
KAFKA_SSL_KEYFILE="${KAFKA_SSL_KEYFILE:-}" \
KAFKA_SSL_KEY_PASSWORD="${KAFKA_SSL_KEY_PASSWORD:-}" \
SOURCE_TOPIC="${SOURCE_TOPIC}" \
REPLAY_PIPELINE_ID="${PIPELINE_ID}" \
REPLAY_SOURCE_BATCH_ID="${SOURCE_BATCH_ID}" \
REPLAY_PAIRS_FILE="${PAIRS_FILE}" \
REPLAY_CONSUMER_GROUP="${REPLAY_CONSUMER_GROUP}" \
  python3 "${log_step_py}"

echo ""
echo "=============================================================="
echo "Replay complete. Confirm the batch reaches BALANCED via"
echo "MONITOR.RECON_COUNTS / MONITOR.BATCH_MANIFEST before assuming this"
echo "incident is resolved — this script only re-feeds the missing"
echo "records, it does not itself flip batch status."
echo "=============================================================="
