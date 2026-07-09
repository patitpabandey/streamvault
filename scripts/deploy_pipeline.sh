#!/usr/bin/env bash
#
#
# scripts/deploy_pipeline.sh — end-to-end single-pipeline deployment
# (README Section 14 item 8).
#
# Usage:
#   PIPELINE_ID=PIPE_CUSTODY_POS_001 ./deploy_pipeline.sh
#   ./deploy_pipeline.sh PIPE_CUSTODY_POS_001
#
# What this does, in order:
#   0. Render + apply per-pipeline Snowflake DDL via
#      snowflake/dag-generator/dag_generator.py --apply. This is run FIRST
#      (not last, despite Section 14 item 8 listing it as step "d") because
#      steps 2/3/5 below all consume artifacts (msk_acls.sh, *.avsc,
#      connector *.json) that dag_generator.py renders into
#      generated/<pipeline_id>/ from the Jinja2 templates under
#      snowflake/templates/, kafka-connect/templates/, and schema-registry/.
#      Those files must exist on disk before we can source/curl/register
#      them — see "Resolved ambiguity" note below.
#   1. Create the 4 Kafka topics (source/valid/reject/dlq) per Section 5.1.
#   2. Apply the MSK ACLs rendered to generated/<PIPELINE_ID>/msk_acls.sh.
#   3. Register the 3 Avro schemas (source/valid/reject) to Confluent
#      Schema Registry with BACKWARD_TRANSITIVE compatibility.
#   4. Deploy the 3 Kafka Connect connectors (s3_source, snowflake_sink,
#      s3_reject_sink) via the Connect REST API.
#
# Resolved ambiguity: Section 14 item 8 lists these as steps (a) topics,
# (b) ACLs, (c) schemas, (d) run dag_generator.py --apply, (e) connectors —
# i.e. dag_generator runs AFTER the ACLs/schema steps that depend on its
# own rendered output. That ordering only works if some earlier CI/build
# step already populated generated/<PIPELINE_ID>/ before this script ran.
# To make this script actually runnable standalone end-to-end, we instead
# invoke dag_generator.py --apply as the FIRST action — it is idempotent
# (CREATE OR REPLACE throughout, per Section 14) and always re-renders
# generated/<PIPELINE_ID>/ from the current CONFIG.PIPELINE_CONFIG /
# CONFIG.PIPELINE_SCHEMA_CONFIG rows, so running it first is always safe
# and guarantees every later step reads fresh, matching artifacts.
#
# Required environment variables (no secrets inline — Section 12.2):
#   PIPELINE_ID                       (or pass as $1)
#   KAFKA_BOOTSTRAP_SERVERS           broker list for kafka-topics.sh / AdminClient
#   KAFKA_CLIENT_CONFIG_FILE          path to a client.properties file with
#                                     security.protocol=SSL + mTLS keystore/
#                                     truststore settings (provisioned by the
#                                     platform, not generated here)
#   SCHEMA_REGISTRY_URL               e.g. https://schema-registry.internal:8081
#   SCHEMA_REGISTRY_CREDS_SECRET_ARN  optional Secrets Manager ARN for SR basic
#                                     auth ("user:pass"); omit if SR uses mTLS only
#   CONNECT_REST_URL                  e.g. https://connect.internal:8083
#   SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE,
#   SNOWFLAKE_DATABASE                Snowflake connection params (used by
#                                     both snowsql queries below and by
#                                     dag_generator.py)
#   SNOWFLAKE_PRIVATE_KEY_SECRET_ARN  Secrets Manager ARN holding the PEM
#                                     private key for key-pair auth
#   AWS_REGION                        region for all `aws secretsmanager` calls
#   GENERATED_DIR                    defaults to ./generated (root that holds
#                                     generated/<PIPELINE_ID>/...)
#   DAG_GENERATOR                    defaults to
#                                     snowflake/dag-generator/dag_generator.py
#
# Fails fast on any error (set -euo pipefail) — a half-deployed pipeline
# (e.g. topics created but ACLs missing) is worse than a script that stops
# and tells you exactly which step failed.

set -euo pipefail

# ---------------------------------------------------------------------------
# 0. Arg / env resolution
# ---------------------------------------------------------------------------

PIPELINE_ID="${1:-${PIPELINE_ID:-}}"
if [[ -z "${PIPELINE_ID}" ]]; then
  echo "ERROR: PIPELINE_ID is required (positional arg or env var)." >&2
  exit 1
fi

: "${KAFKA_BOOTSTRAP_SERVERS:?KAFKA_BOOTSTRAP_SERVERS is required}"
: "${KAFKA_CLIENT_CONFIG_FILE:?KAFKA_CLIENT_CONFIG_FILE is required}"
: "${SCHEMA_REGISTRY_URL:?SCHEMA_REGISTRY_URL is required}"
: "${CONNECT_REST_URL:?CONNECT_REST_URL is required}"
: "${SNOWFLAKE_ACCOUNT:?SNOWFLAKE_ACCOUNT is required}"
: "${SNOWFLAKE_USER:?SNOWFLAKE_USER is required}"
: "${SNOWFLAKE_PRIVATE_KEY_SECRET_ARN:?SNOWFLAKE_PRIVATE_KEY_SECRET_ARN is required}"
: "${AWS_REGION:?AWS_REGION is required}"

GENERATED_DIR="${GENERATED_DIR:-./generated}"
DAG_GENERATOR="${DAG_GENERATOR:-snowflake/dag-generator/dag_generator.py}"
PIPELINE_GEN_DIR="${GENERATED_DIR}/${PIPELINE_ID}"

echo "=============================================================="
echo "StreamVault deploy_pipeline.sh — PIPELINE_ID=${PIPELINE_ID}"
echo "=============================================================="

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

log_step() {
  echo ""
  echo "----- STEP $1: $2 -----"
}

# Pulls a Secrets Manager secret string to stdout. Never echoed to logs by
# callers below.
get_secret() {
  aws secretsmanager get-secret-value \
    --region "${AWS_REGION}" \
    --secret-id "$1" \
    --query 'SecretString' \
    --output text
}

# Runs a scalar Snowflake query via snowsql and returns the single trimmed
# result value. Private key is materialized to a 0600 tempfile for the
# duration of the call only, then removed.
SF_KEY_TMP="$(mktemp)"
chmod 600 "${SF_KEY_TMP}"
cleanup() { rm -f "${SF_KEY_TMP}"; }
trap cleanup EXIT

get_secret "${SNOWFLAKE_PRIVATE_KEY_SECRET_ARN}" > "${SF_KEY_TMP}"

sf_query_scalar() {
  local sql="$1"
  snowsql \
    --accountname "${SNOWFLAKE_ACCOUNT}" \
    --username "${SNOWFLAKE_USER}" \
    --rolename "${SNOWFLAKE_ROLE:-}" \
    --warehouse "${SNOWFLAKE_WAREHOUSE:-}" \
    --dbname "${SNOWFLAKE_DATABASE:-STREAMVAULT}" \
    --schemaname CONFIG \
    --private-key-path "${SF_KEY_TMP}" \
    -o output_format=plain -o header=false -o timing=false -o friendly=false \
    -q "${sql}" | tr -d '\r' | sed '/^\s*$/d' | head -n1
}

# ---------------------------------------------------------------------------
# Load pipeline_config row up front — every later step needs these values
# ---------------------------------------------------------------------------

log_step 0a "Loading pipeline_config for ${PIPELINE_ID}"

SOURCE_TOPIC="$(sf_query_scalar "SELECT SOURCE_TOPIC FROM CONFIG.PIPELINE_CONFIG WHERE PIPELINE_ID='${PIPELINE_ID}';")"
VALID_TOPIC="$(sf_query_scalar "SELECT VALID_TOPIC FROM CONFIG.PIPELINE_CONFIG WHERE PIPELINE_ID='${PIPELINE_ID}';")"
REJECT_TOPIC="$(sf_query_scalar "SELECT REJECT_TOPIC FROM CONFIG.PIPELINE_CONFIG WHERE PIPELINE_ID='${PIPELINE_ID}';")"
DLQ_TOPIC="$(sf_query_scalar "SELECT DLQ_TOPIC FROM CONFIG.PIPELINE_CONFIG WHERE PIPELINE_ID='${PIPELINE_ID}';")"
SOURCE_PARTITION_COUNT="$(sf_query_scalar "SELECT SOURCE_PARTITION_COUNT FROM CONFIG.PIPELINE_CONFIG WHERE PIPELINE_ID='${PIPELINE_ID}';")"
SOURCE_SCHEMA_SUBJECT="$(sf_query_scalar "SELECT SOURCE_SCHEMA_SUBJECT FROM CONFIG.PIPELINE_CONFIG WHERE PIPELINE_ID='${PIPELINE_ID}';")"
VALID_SCHEMA_SUBJECT="$(sf_query_scalar "SELECT VALID_SCHEMA_SUBJECT FROM CONFIG.PIPELINE_CONFIG WHERE PIPELINE_ID='${PIPELINE_ID}';")"
REJECT_SCHEMA_SUBJECT="$(sf_query_scalar "SELECT REJECT_SCHEMA_SUBJECT FROM CONFIG.PIPELINE_CONFIG WHERE PIPELINE_ID='${PIPELINE_ID}';")"

if [[ -z "${SOURCE_TOPIC}" || "${SOURCE_TOPIC}" == "NULL" ]]; then
  echo "ERROR: no CONFIG.PIPELINE_CONFIG row found for PIPELINE_ID=${PIPELINE_ID}" >&2
  exit 1
fi

echo "  source_topic=${SOURCE_TOPIC}"
echo "  valid_topic=${VALID_TOPIC}"
echo "  reject_topic=${REJECT_TOPIC}"
echo "  dlq_topic=${DLQ_TOPIC}"
echo "  source_partition_count=${SOURCE_PARTITION_COUNT}"

# ---------------------------------------------------------------------------
# STEP 0b: render + apply Snowflake DDL (also renders msk_acls.sh, *.avsc,
# connector json into generated/<PIPELINE_ID>/ — see header note)
# ---------------------------------------------------------------------------

log_step "0b" "Rendering templates + applying Snowflake DDL via dag_generator.py"

python "${DAG_GENERATOR}" --pipeline-id "${PIPELINE_ID}" --apply

if [[ ! -d "${PIPELINE_GEN_DIR}" ]]; then
  echo "ERROR: expected dag_generator.py to render ${PIPELINE_GEN_DIR}/ but it does not exist." >&2
  exit 1
fi

# ---------------------------------------------------------------------------
# STEP 1: create the 4 Kafka topics (Section 5.1)
# ---------------------------------------------------------------------------

log_step 1 "Creating Kafka topics (source/valid/reject/dlq)"

create_topic() {
  local topic="$1" partitions="$2" retention_ms="$3" extra_configs="$4"
  echo "  creating topic ${topic} (partitions=${partitions}, retention.ms=${retention_ms})"
  kafka-topics.sh \
    --bootstrap-server "${KAFKA_BOOTSTRAP_SERVERS}" \
    --command-config "${KAFKA_CLIENT_CONFIG_FILE}" \
    --create --if-not-exists \
    --topic "${topic}" \
    --partitions "${partitions}" \
    --replication-factor 3 \
    --config "retention.ms=${retention_ms}" \
    --config "compression.type=snappy" \
    ${extra_configs}
}

SEVEN_DAYS_MS=$((7 * 24 * 60 * 60 * 1000))
THIRTY_DAYS_MS=$((30 * 24 * 60 * 60 * 1000))

# Source: partitions per config (12-48), RF3, min.insync.replicas=2, 7d, snappy
create_topic "${SOURCE_TOPIC}" "${SOURCE_PARTITION_COUNT}" "${SEVEN_DAYS_MS}" \
  "--config min.insync.replicas=2"

# Valid: same partitions as source, RF3, 7d
create_topic "${VALID_TOPIC}" "${SOURCE_PARTITION_COUNT}" "${SEVEN_DAYS_MS}" \
  "--config min.insync.replicas=2"

# Reject: 6 partitions, RF3, 7d
create_topic "${REJECT_TOPIC}" 6 "${SEVEN_DAYS_MS}" ""

# DLQ: 3 partitions, RF3, 30d
create_topic "${DLQ_TOPIC}" 3 "${THIRTY_DAYS_MS}" ""

echo "  NOTE: streamvault.batch.manifest (12 partitions/RF3/7d) and"
echo "        streamvault.alerts (6 partitions/RF3/30d) are shared, cluster-"
echo "        level topics created once at cluster bootstrap time, not per"
echo "        pipeline — intentionally not (re)created here."

# ---------------------------------------------------------------------------
# STEP 2: apply MSK ACLs rendered by msk_acls.sh.j2
# ---------------------------------------------------------------------------

log_step 2 "Applying MSK ACLs"

MSK_ACLS_SCRIPT="${PIPELINE_GEN_DIR}/msk_acls.sh"
if [[ ! -f "${MSK_ACLS_SCRIPT}" ]]; then
  echo "ERROR: ${MSK_ACLS_SCRIPT} not found — dag_generator.py should have rendered it from snowflake/templates/msk_acls.sh.j2" >&2
  exit 1
fi

echo "  executing ${MSK_ACLS_SCRIPT}"
# shellcheck disable=SC1090
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS}" \
KAFKA_CLIENT_CONFIG_FILE="${KAFKA_CLIENT_CONFIG_FILE}" \
  bash "${MSK_ACLS_SCRIPT}"

# ---------------------------------------------------------------------------
# STEP 3: register Avro schemas (source/valid/reject) — BACKWARD_TRANSITIVE
# ---------------------------------------------------------------------------

log_step 3 "Registering Avro schemas to Schema Registry"

SR_AUTH_ARGS=()
if [[ -n "${SCHEMA_REGISTRY_CREDS_SECRET_ARN:-}" ]]; then
  SR_CREDS="$(get_secret "${SCHEMA_REGISTRY_CREDS_SECRET_ARN}")"
  SR_AUTH_ARGS=(-u "${SR_CREDS}")
fi

register_schema() {
  local subject="$1" avsc_file="$2"
  if [[ ! -f "${avsc_file}" ]]; then
    echo "ERROR: rendered schema file not found: ${avsc_file}" >&2
    exit 1
  fi

  echo "  setting BACKWARD_TRANSITIVE compatibility on subject ${subject}"
  curl -sf "${SR_AUTH_ARGS[@]}" -X PUT \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data '{"compatibility": "BACKWARD_TRANSITIVE"}' \
    "${SCHEMA_REGISTRY_URL}/config/${subject}" > /dev/null

  echo "  registering schema for subject ${subject} from ${avsc_file}"
  local payload
  payload="$(jq -Rs '{schema: .}' "${avsc_file}")"
  curl -sf "${SR_AUTH_ARGS[@]}" -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data "${payload}" \
    "${SCHEMA_REGISTRY_URL}/subjects/${subject}/versions" > /dev/null
}

register_schema "${SOURCE_SCHEMA_SUBJECT}" "${PIPELINE_GEN_DIR}/schema-registry/source.avsc"
register_schema "${VALID_SCHEMA_SUBJECT}" "${PIPELINE_GEN_DIR}/schema-registry/valid.avsc"
register_schema "${REJECT_SCHEMA_SUBJECT}" "${PIPELINE_GEN_DIR}/schema-registry/reject.avsc"

# ---------------------------------------------------------------------------
# STEP 4: deploy the 3 Kafka Connect connectors
# ---------------------------------------------------------------------------

log_step 4 "Deploying Kafka Connect connectors"

deploy_connector() {
  local name="$1" config_file="$2"
  if [[ ! -f "${config_file}" ]]; then
    echo "ERROR: rendered connector config not found: ${config_file}" >&2
    exit 1
  fi
  echo "  deploying connector ${name} from ${config_file}"
  # Connect's PUT /connectors/<name>/config expects the *config* object body
  # (no top-level "name"/"config" wrapper) — extract .config if the rendered
  # file is a full create-connector payload, else use it as-is.
  local body
  if jq -e 'has("config")' "${config_file}" > /dev/null 2>&1; then
    body="$(jq -c '.config' "${config_file}")"
  else
    body="$(cat "${config_file}")"
  fi
  curl -sf -X PUT \
    -H "Content-Type: application/json" \
    --data "${body}" \
    "${CONNECT_REST_URL}/connectors/${name}/config" > /dev/null
}

deploy_connector "s3-source-${PIPELINE_ID}" "${PIPELINE_GEN_DIR}/kafka-connect/s3_source.json"
deploy_connector "snowflake-sink-${PIPELINE_ID}" "${PIPELINE_GEN_DIR}/kafka-connect/snowflake_sink.json"
deploy_connector "s3-reject-sink-${PIPELINE_ID}" "${PIPELINE_GEN_DIR}/kafka-connect/s3_reject_sink.json"

echo ""
echo "=============================================================="
echo "Deployment complete for PIPELINE_ID=${PIPELINE_ID}"
echo "=============================================================="
