#!/usr/bin/env python3
"""
StreamVault dag_generator.py — renders every Jinja2 template in
schema-registry/, kafka-connect/templates/ and snowflake/templates/ once per
active pipeline in CONFIG.PIPELINE_CONFIG, and (behind --apply) executes the
idempotent Snowflake DDL it produced. This is the ONLY place the
STRING|INT|LONG|DOUBLE|BOOLEAN|DATE|TIMESTAMP canonical type contract is
translated into Avro / Snowflake / Athena types — every template calls back
into the filters registered here rather than inventing its own mapping.

Adding a pipeline requires zero code changes to this file: insert a row into
CONFIG.PIPELINE_CONFIG + CONFIG.PIPELINE_SCHEMA_CONFIG, then run this script.

--------------------------------------------------------------------------
JINJA2 CONTEXT CONTRACT (the exact dict passed to every template.render())
--------------------------------------------------------------------------
{
  "pipeline": {
      # every CONFIG.PIPELINE_CONFIG column, lowercased, unchanged in value,
      # e.g. pipeline.pipeline_id, pipeline.business_key_column,
      # pipeline.bronze_table, pipeline.client_account_locator, ...
      # plus these DERIVED fields computed by build_pipeline_dict():
      "business_area_lower": "custody_position",       # BUSINESS_AREA.lower()
      "pascal_id":            "PipeCustodyPos001",      # PascalCase(pipeline_id)
      "bronze_stream":        "BRONZE.PIPE_CUSTODY_POS_001_STREAM",
      "sp_bronze_to_silver":  "SILVER.SP_BRONZE_TO_SILVER_PIPE_CUSTODY_POS_001",
      "sp_dq_gate":           "SILVER.SP_DQ_GATE_PIPE_CUSTODY_POS_001",
      "sp_silver_to_gold":    "GOLD.SP_SILVER_TO_GOLD_PIPE_CUSTODY_POS_001",
      "root_task":            "ORCHESTRATION.PIPE_CUSTODY_POS_001_ROOT_TASK",
      "dq_gate_task":         "ORCHESTRATION.PIPE_CUSTODY_POS_001_DQ_GATE_TASK",
      "gold_merge_task":      "ORCHESTRATION.PIPE_CUSTODY_POS_001_GOLD_MERGE_TASK",
      "has_client_id":        True,   # whether a 'client_id' field exists for this pipeline
      "silver_cluster_cols":  "VALUE_DATE, ACCOUNT_KEY",
      "gold_cluster_cols":    "VALUE_DATE, CLIENT_ID",
  },
  "fields": [
      # ALL business fields from CONFIG.PIPELINE_SCHEMA_CONFIG for this
      # pipeline (EFFECTIVE_TO IS NULL), ordered by field_order ascending,
      # INCLUDING PII fields. Each field dict has every PIPELINE_SCHEMA_CONFIG
      # column, lowercased: field_name, field_order, data_type, is_nullable,
      # is_pii, is_cde, is_business_key, max_length, min_value, max_value,
      # allowed_values, catalog_version. Used verbatim by the Avro templates
      # (source/valid/reject all mirror the raw incoming field set).
  ],
  "silver_fields": [
      # subset of `fields`: excludes field_name == 'source_batch_id' (already
      # a fixed lineage column in Silver/Gold) and excludes is_pii == True
      # (PII is nulled upstream by the Preprocessor; the README's own worked
      # Silver DDL already drops its one PII column entirely rather than
      # carrying an always-null column — this generalizes that via is_pii).
      # Used by silver.sql.j2, procs.sql.j2 (SP_BRONZE_TO_SILVER SELECT list).
  ],
  "gold_fields": [
      # Same filter as silver_fields (see RESOLVED AMBIGUITY in the "Gold
      # field set" note below). Used by gold.sql.j2, procs.sql.j2
      # (SP_SILVER_TO_GOLD MERGE columns), secured_view.sql.j2.
  ],
  "gold_update_fields": [
      # gold_fields minus the business_key_column field itself (can't SET
      # the MERGE join key inside its own WHEN MATCHED UPDATE SET clause).
      # Used only by procs.sql.j2.
  ],
  "reject_fields": [
      # subset of `fields`: excludes is_pii == True (PII should not reach
      # Athena either); ALSO excludes field_name == 'source_batch_id' for the
      # same reason as silver_fields (athena_reject.sql.j2 declares it as a
      # fixed lineage column already). Used only by athena_reject.sql.j2.
  ],
  "runtime": {
      # non-secret, environment-driven endpoints — never hardcoded, never a
      # secret value itself (actual secrets are resolved at connector-start
      # time by the Kafka Connect / MSK Connect secret provider):
      "schema_registry_url":   "$SCHEMA_REGISTRY_URL env var or literal placeholder",
      "snowflake_account_url": "$SNOWFLAKE_ACCOUNT_URL env var or literal placeholder",
      "snowflake_service_user":"$SNOWFLAKE_SERVICE_USER env var or literal placeholder",
      "kms_key_arn":           "$REJECTS_KMS_KEY_ARN env var or literal placeholder",
  },
  "generated_ts": "2026-07-07T00:00:00Z",   # ISO8601, informational only
  "generator_version": "1.0",
}

Jinja2 filters registered on the Environment (all pure functions below):
  | avro_field        field-dict -> {"name":..,"type":..,["default":null]}
                      (enforces the PII-nullable rule; raises AssertionError
                      if is_pii=TRUE and is_nullable=FALSE in config)
  | tojson            json.dumps() — used after avro_field to serialize inline
  | snowflake_type     field-dict -> bare Snowflake SQL type, e.g. "VARCHAR(256)"
  | col_ddl            field-dict -> "FIELDNAME TYPE[ NOT NULL]"
  | bronze_extract     field-dict -> "RECORD_CONTENT:field::TYPE" extraction
                       expression (or TO_TIMESTAMP_NTZ(...) for TIMESTAMP)
  | athena_type        field-dict -> Athena/Hive type, e.g. "bigint"
  | masking_policy     field-dict -> "GOVERNANCE.MASK_<TYPE>_VALUE" policy name
  | pascal             str -> PascalCase str (also precomputed as pipeline.pascal_id)
  | upper               built-in Jinja2 filter, used directly on field.field_name

--------------------------------------------------------------------------
RESOLVED AMBIGUITIES (see also the header comment of each .j2 template)
--------------------------------------------------------------------------
* CREATE OR REPLACE vs CREATE TABLE IF NOT EXISTS: Section 14 item 4 asks for
  "idempotent CREATE OR REPLACE throughout", but Bronze/Silver/Gold are
  data-bearing history tables. CREATE OR REPLACE TABLE would silently drop
  all landed data on every regeneration, directly violating the Section 1.1
  hard constraint "No missing records". Tables/streams use
  CREATE TABLE/STREAM IF NOT EXISTS; procs/tasks/views/policies/shares/
  listings (stateless code objects, always safe to redefine) use
  CREATE OR REPLACE.
* Gold field set: the README's worked Gold DDL (9.5) additionally drops
  RECORD_ID and COUNTRY_CODE versus its own Silver DDL, with no config flag
  (analogous to is_pii) to say "lineage-only, drop before Gold" for
  arbitrary business areas. gold_fields is therefore kept IDENTICAL to
  silver_fields (a superset of the doc's illustrative trim) rather than
  guessing which fields to drop per business area.
* CLIENT_TIER join in the DQ gate volume check (9.4): the doc joins a
  CLIENT_TIER table that doesn't exist in Section 3's config tables.
  pipeline_config.CLIENT_TIER is a per-PIPELINE tier, not per-client, so no
  such table is joined. (Superseded by the INGESTION_MODE decision below —
  the volume check is no longer gated on tier at all.)
* VOLUME_CHECK scope (post-9.4, added after go-live): the 2-minute
  end-to-end SLA and the daily-baseline stddev math in VOLUME_CHECK are
  incompatible for STREAMING pipelines — a 1-minute ROOT_TASK tick only ever
  sees a sliver of a day's volume, so comparing it against
  MONITOR.DAILY_CLIENT_COUNTS would false-positive constantly. VOLUME_CHECK
  is therefore gated on pipeline.ingestion_mode == 'BATCH' (a fixed
  once-daily ROOT_TASK, via BATCH_SCHEDULE_CRON) rather than CLIENT_TIER —
  it runs regardless of tier for any BATCH pipeline, and never for a
  STREAMING one.
* Task-chain batch-id propagation (9.1): "CALL SP_X(batch)" has no defined
  mechanism for a TASK (as opposed to an explicit caller) to obtain `batch`.
  This uses Snowflake's SYSTEM$GET_PREDECESSOR_RETURN_VALUE(), with
  SP_BRONZE_TO_SILVER returning the SOURCE_BATCH_ID it just landed and
  SP_DQ_GATE passing it straight through on success.
* Task naming: doc literal is "PIPE_<id>_ROOT_TASK", but real pipeline_ids
  already start with "PIPE_" (see config/seed), so task names use
  "<pipeline_id>_ROOT_TASK" etc. to avoid "PIPE_PIPE_..." duplication.
* S3 raw prefix / reject prefix: generalized to
  "<business_area_lower>/raw/<pipeline_id>/" (source) and reuse
  pipeline_config.reject_s3_prefix verbatim (reject), matching the
  generalization already present in config/seed/pipeline_config_seed.sql.
* Athena reject table columns: the doc's worked example lists only a curated
  subset of columns; this generates the FULL non-PII business field set
  instead, for genuine debuggability (see athena_reject.sql.j2 header).
* Cluster keys: doc's CLUSTER BY (VALUE_DATE, ACCOUNT_KEY) / (VALUE_DATE,
  CLIENT_ID) are custody-specific literal column names. Generalized to
  "first DATE-typed field (if any) + business_key_column" for Silver, and
  "first DATE-typed field (if any) + CLIENT_ID (if present, else the
  business key)" for Gold — CLIENT_ID is present in all 5 seed pipelines and
  is a reasonable universal assumption for a bank's per-client contracts.

--------------------------------------------------------------------------
DELIBERATE TODOs (not resolved — left for a follow-up / a different agent)
--------------------------------------------------------------------------
* Multi-batch-per-tick: if two SOURCE_BATCH_IDs for one pipeline land within
  the same 1-minute ROOT_TASK window, SP_BRONZE_TO_SILVER inserts rows for
  both but propagates only one (MAX()) batch id down the DQ-gate/Gold-merge
  chain that tick; the other batch's rows are gated on a later tick. Fine
  for correctness (nothing is double-published) but adds latency versus the
  2-minute SLA in that edge case. A pending-batches queue table would remove
  this if it becomes common for a given pipeline.
* Whether the Preprocessor actually nulls PII fields on the REJECT branch
  (not just the valid branch) before produce is a Preprocessor-owned
  decision (different agent) — flagged in reject.avsc.j2 and
  athena_reject.sql.j2 since the reject path also leaves the preprocessor
  via S3 -> Athena and the same hard constraint applies.
* CDE masking policy selection is purely type-driven
  (masking_policy_for()); it does not distinguish "this NUMBER is a
  monetary amount" from "this NUMBER is a rate/percentage" — both get
  MASK_FINANCIAL_VALUE. Acceptable for this generation but worth revisiting
  if finer-grained masking semantics are ever needed per field.
"""

import argparse
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from jinja2 import Environment, FileSystemLoader, StrictUndefined

REPO_ROOT = Path(__file__).resolve().parents[2]

# --------------------------------------------------------------------------
# Canonical type contract: data_type (CONFIG.PIPELINE_SCHEMA_CONFIG) ->
# avro_type(field) -> snowflake_type(field). Also extended (not part of the
# two mandated filters, but reusing the same canonical types) to
# athena_type(field) for the Athena reject DDL and bronze_extract(field) for
# the RECORD_CONTENT:field::TYPE extraction expressions in SP_BRONZE_TO_SILVER.
# --------------------------------------------------------------------------

_AVRO_BASE_TYPE = {
    "STRING": "string",
    "INT": "int",
    "LONG": "long",
    "DOUBLE": "double",
    "BOOLEAN": "boolean",
    "DATE": {"type": "int", "logicalType": "date"},
    "TIMESTAMP": {"type": "long", "logicalType": "timestamp-millis"},
}

_ATHENA_TYPE = {
    "STRING": "string",
    "INT": "int",
    "LONG": "bigint",
    "DOUBLE": "double",
    "BOOLEAN": "boolean",
    "DATE": "date",
    "TIMESTAMP": "bigint",  # kept as epoch-millis bigint, matching the doc's own `processing_ts bigint`
}

_MASKING_POLICY = {
    "STRING": "GOVERNANCE.MASK_STRING_VALUE",
    "INT": "GOVERNANCE.MASK_FINANCIAL_VALUE",
    "LONG": "GOVERNANCE.MASK_FINANCIAL_VALUE",
    "DOUBLE": "GOVERNANCE.MASK_FINANCIAL_VALUE",
    "DATE": "GOVERNANCE.MASK_DATE_VALUE",
    "BOOLEAN": "GOVERNANCE.MASK_BOOLEAN_VALUE",
    "TIMESTAMP": "GOVERNANCE.MASK_TIMESTAMP_VALUE",
}

_KNOWN_TYPES = set(_AVRO_BASE_TYPE)


def _require_known_type(data_type, field):
    if data_type not in _KNOWN_TYPES:
        raise ValueError(
            f"Unknown canonical data_type '{data_type}' for field "
            f"'{field.get('field_name')}' (pipeline {field.get('pipeline_id')}). "
            f"Expected one of {sorted(_KNOWN_TYPES)}."
        )


def avro_field(field):
    """field-dict -> Avro field object, enforcing the Section 6.3 PII rule.

    PII fields MUST be a nullable union regardless of is_nullable. If a field
    is marked is_pii=TRUE AND is_nullable=FALSE in CONFIG.PIPELINE_SCHEMA_CONFIG
    that is a config error (the Preprocessor will null the field before
    produce, and a non-nullable union would break serialization the first
    time that actually happens) — fail loudly rather than silently override.
    """
    data_type = field["data_type"]
    _require_known_type(data_type, field)
    is_pii = bool(field["is_pii"])
    is_nullable = bool(field["is_nullable"])
    if is_pii and not is_nullable:
        raise AssertionError(
            f"CONFIG.PIPELINE_SCHEMA_CONFIG error: field '{field['field_name']}' "
            f"in pipeline '{field.get('pipeline_id')}' is IS_PII=TRUE but "
            f"IS_NULLABLE=FALSE. PII fields are nulled by the Preprocessor "
            f"before produce (Section 1.1) — a non-nullable Avro union would "
            f"break serialization. Fix the config row (set IS_NULLABLE=TRUE) "
            f"before regenerating."
        )
    base = _AVRO_BASE_TYPE[data_type]
    obj = {"name": field["field_name"]}
    if is_pii or is_nullable:
        obj["type"] = ["null", base]
        obj["default"] = None
    else:
        obj["type"] = base
    return obj


def snowflake_type(field):
    """field-dict -> bare Snowflake SQL column type (no nullability suffix)."""
    data_type = field["data_type"]
    _require_known_type(data_type, field)
    if data_type == "STRING":
        length = field.get("max_length") or 256
        return f"VARCHAR({int(length)})"
    if data_type == "INT":
        return "NUMBER(10,0)"
    if data_type == "LONG":
        return "NUMBER(19,0)"
    if data_type == "DOUBLE":
        return "NUMBER(20,6)"
    if data_type == "BOOLEAN":
        return "BOOLEAN"
    if data_type == "DATE":
        return "DATE"
    if data_type == "TIMESTAMP":
        return "TIMESTAMP_NTZ"
    raise AssertionError("unreachable")  # _require_known_type already guards this


def col_ddl(field):
    """field-dict -> 'FIELDNAME TYPE[ NOT NULL]' column definition line."""
    name = field["field_name"].upper()
    sf_type = snowflake_type(field)
    suffix = "" if field["is_nullable"] else " NOT NULL"
    return f"{name} {sf_type}{suffix}"


def bronze_extract(field, source_expr=None):
    """field-dict -> RECORD_CONTENT:<field>::TYPE extraction expression used
    in SP_BRONZE_TO_SILVER's SELECT list. TIMESTAMP fields are epoch-millis
    NUMBER in the VARIANT and need TO_TIMESTAMP_NTZ(.../1000), matching
    Section 9.3's worked example exactly.
    """
    data_type = field["data_type"]
    _require_known_type(data_type, field)
    src = source_expr or f"RECORD_CONTENT:{field['field_name']}"
    if data_type == "STRING":
        return f"{src}::VARCHAR"
    if data_type == "INT":
        return f"{src}::NUMBER(10,0)"
    if data_type == "LONG":
        return f"{src}::NUMBER(19,0)"
    if data_type == "DOUBLE":
        return f"{src}::NUMBER(20,6)"
    if data_type == "BOOLEAN":
        return f"{src}::BOOLEAN"
    if data_type == "DATE":
        return f"{src}::DATE"
    if data_type == "TIMESTAMP":
        return f"TO_TIMESTAMP_NTZ({src}::NUMBER / 1000)"
    raise AssertionError("unreachable")


def athena_type(field):
    data_type = field["data_type"]
    _require_known_type(data_type, field)
    return _ATHENA_TYPE[data_type]


def masking_policy_for(field):
    data_type = field["data_type"]
    _require_known_type(data_type, field)
    return _MASKING_POLICY[data_type]


def pascal_case(value):
    parts = re.split(r"[^0-9a-zA-Z]+", value)
    return "".join(p[:1].upper() + p[1:].lower() for p in parts if p)


# --------------------------------------------------------------------------
# Config loading — live Snowflake (primary, per spec) or an offline seed-file
# parser (dev/test convenience so templates can be exercised without live
# credentials; parses the exact MERGE ... VALUES tuples in
# config/seed/*.sql — not a spec requirement, purely additive).
# --------------------------------------------------------------------------

PIPELINE_CONFIG_COLUMNS = [
    "pipeline_id", "pipeline_name", "business_area", "pipeline_group",
    "source_topic", "valid_topic", "reject_topic", "dlq_topic",
    "source_schema_subject", "valid_schema_subject", "reject_schema_subject",
    "business_key_column", "source_partition_count",
    "bronze_table", "silver_table", "gold_table", "secured_view_name", "listing_name",
    "client_account_locator", "reject_s3_prefix", "client_tier",
    "volume_stddev_threshold", "volume_lookback_days",
    "max_retry_attempts", "retry_backoff_ms", "producer_timeout_ms",
    "datazone_asset_id", "data_contract_ref", "sla_seconds",
    "ingestion_mode", "batch_schedule_cron", "active",
]

PIPELINE_SCHEMA_CONFIG_COLUMNS = [
    "pipeline_id", "field_name", "field_order", "data_type", "is_nullable",
    "is_pii", "is_cde", "is_business_key", "max_length", "min_value", "max_value",
    "allowed_values", "catalog_version", "effective_from", "effective_to",
]


def get_snowflake_connection():
    """Connects using env vars only — never hardcoded credentials. Key-pair
    auth (SNOWFLAKE_PRIVATE_KEY_PATH) is preferred per Section 8.1; a plain
    password is accepted as a local/dev fallback only.
    """
    import os
    import snowflake.connector

    account = os.environ.get("SNOWFLAKE_ACCOUNT")
    user = os.environ.get("SNOWFLAKE_USER")
    if not account or not user:
        raise RuntimeError(
            "SNOWFLAKE_ACCOUNT and SNOWFLAKE_USER must be set as environment "
            "variables (never hardcode credentials in this file)."
        )
    kwargs = dict(
        account=account,
        user=user,
        role=os.environ.get("SNOWFLAKE_ROLE", "STREAMVAULT_ETL_SERVICE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "STREAMVAULT"),
        schema="CONFIG",
    )
    private_key_path = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH")
    password = os.environ.get("SNOWFLAKE_PASSWORD")
    if private_key_path:
        from cryptography.hazmat.primitives import serialization

        passphrase = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
        pem = Path(private_key_path).read_bytes()
        p_key = serialization.load_pem_private_key(
            pem, password=passphrase.encode() if passphrase else None
        )
        kwargs["private_key"] = p_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    elif password:
        kwargs["password"] = password
    else:
        raise RuntimeError(
            "Set SNOWFLAKE_PRIVATE_KEY_PATH (preferred, AWS Secrets Manager-"
            "injected at runtime) or SNOWFLAKE_PASSWORD (dev fallback only)."
        )
    return snowflake.connector.connect(**kwargs)


def fetch_pipeline_configs(conn, pipeline_id=None, business_area=None):
    import snowflake.connector

    cur = conn.cursor(snowflake.connector.DictCursor)
    sql = "SELECT * FROM CONFIG.PIPELINE_CONFIG WHERE ACTIVE = TRUE"
    params = []
    if pipeline_id:
        sql += " AND PIPELINE_ID = %s"
        params.append(pipeline_id)
    if business_area:
        sql += " AND BUSINESS_AREA = %s"
        params.append(business_area)
    cur.execute(sql, params)
    return [{k.lower(): v for k, v in row.items()} for row in cur.fetchall()]


def fetch_schema_fields(conn, pipeline_id):
    import snowflake.connector

    cur = conn.cursor(snowflake.connector.DictCursor)
    cur.execute(
        "SELECT * FROM CONFIG.PIPELINE_SCHEMA_CONFIG "
        "WHERE PIPELINE_ID = %s AND EFFECTIVE_TO IS NULL ORDER BY FIELD_ORDER",
        (pipeline_id,),
    )
    return [{k.lower(): v for k, v in row.items()} for row in cur.fetchall()]


def _split_top_level(s):
    """Split a SQL tuple's inner text on top-level commas, respecting quotes."""
    parts, cur, in_str, i = [], "", False, 0
    while i < len(s):
        c = s[i]
        if in_str:
            cur += c
            if c == "'":
                if s[i + 1 : i + 2] == "'":
                    cur += "'"
                    i += 1
                else:
                    in_str = False
        else:
            if c == "'":
                in_str = True
                cur += c
            elif c == "," :
                parts.append(cur)
                cur = ""
            else:
                cur += c
        i += 1
    if cur.strip() != "" or parts:
        parts.append(cur)
    return [p.strip() for p in parts]


def _parse_literal(tok):
    tok = tok.strip()
    if tok.upper() == "NULL":
        return None
    if tok.upper() == "TRUE":
        return True
    if tok.upper() == "FALSE":
        return False
    if tok.startswith("'") and tok.endswith("'"):
        return tok[1:-1].replace("''", "'")
    try:
        return int(tok)
    except ValueError:
        pass
    try:
        return float(tok)
    except ValueError:
        return tok


def _strip_line_comments(sql_text):
    """Strip `-- ...` line comments so a stray word like "values" inside a
    comment can never be mistaken for the VALUES keyword below."""
    return "\n".join(re.sub(r"--.*$", "", line) for line in sql_text.splitlines())


def _extract_value_tuples(sql_text):
    """Extract each top-level (...) tuple's inner text from a
    `... VALUES (...), (...), ... AS src (...)` MERGE statement.
    """
    sql_text = _strip_line_comments(sql_text)
    match = re.search(r"\bVALUES\b", sql_text, flags=re.IGNORECASE)
    if not match:
        raise ValueError("No VALUES keyword found in seed SQL file.")
    body = sql_text[match.end():]
    tuples, depth, cur, in_str, started = [], 0, "", False, False
    i = 0
    while i < len(body):
        c = body[i]
        if in_str:
            cur += c
            if c == "'":
                if body[i + 1 : i + 2] == "'":
                    cur += "'"
                    i += 1
                else:
                    in_str = False
            i += 1
            continue
        if c == "'":
            in_str = True
            cur += c
        elif c == "(":
            depth += 1
            if depth == 1:
                cur = ""
                started = True
            else:
                cur += c
        elif c == ")":
            depth -= 1
            if depth == 0 and started:
                tuples.append(cur)
                cur = ""
                started = False
                # stop once we hit the "AS src (" column-list tuple that
                # follows the VALUES list (depth returns to 0 and the next
                # non-space text is "AS")
                lookahead = body[i + 1 :].lstrip()
                if lookahead.upper().startswith("AS "):
                    break
            else:
                cur += c
        else:
            if depth >= 1:
                cur += c
        i += 1
    return tuples


def parse_seed_pipeline_config(path, pipeline_id=None, business_area=None):
    text = Path(path).read_text(encoding="utf-8")
    rows = []
    for t in _extract_value_tuples(text):
        vals = [_parse_literal(v) for v in _split_top_level(t)]
        row = dict(zip(PIPELINE_CONFIG_COLUMNS, vals))
        if not row.get("active"):
            continue
        if pipeline_id and row["pipeline_id"] != pipeline_id:
            continue
        if business_area and row["business_area"] != business_area:
            continue
        rows.append(row)
    return rows


def parse_seed_schema_config(path):
    text = Path(path).read_text(encoding="utf-8")
    by_pipeline = {}
    for t in _extract_value_tuples(text):
        vals = [_parse_literal(v) for v in _split_top_level(t)]
        row = dict(zip(PIPELINE_SCHEMA_CONFIG_COLUMNS, vals))
        if row.get("effective_to") is not None:
            continue
        by_pipeline.setdefault(row["pipeline_id"], []).append(row)
    for pid in by_pipeline:
        by_pipeline[pid].sort(key=lambda r: r["field_order"])
    return by_pipeline


# --------------------------------------------------------------------------
# Context building
# --------------------------------------------------------------------------

def build_pipeline_dict(row):
    pipeline = dict(row)
    pipeline_id = pipeline["pipeline_id"]
    pipeline["business_area_lower"] = (pipeline.get("business_area") or "").lower()
    pipeline["pascal_id"] = pascal_case(pipeline_id)
    pipeline["business_key_column"] = (pipeline["business_key_column"] or "").upper()

    ingestion_mode = pipeline.get("ingestion_mode")
    if ingestion_mode not in ("STREAMING", "BATCH"):
        raise ValueError(
            f"CONFIG.PIPELINE_CONFIG error: pipeline '{pipeline_id}' has "
            f"INGESTION_MODE='{ingestion_mode}', expected 'STREAMING' or 'BATCH'."
        )
    if ingestion_mode == "BATCH" and not pipeline.get("batch_schedule_cron"):
        raise ValueError(
            f"CONFIG.PIPELINE_CONFIG error: pipeline '{pipeline_id}' has "
            f"INGESTION_MODE='BATCH' but no BATCH_SCHEDULE_CRON set — "
            f"ROOT_TASK would have no schedule to render."
        )

    schema, table = pipeline["bronze_table"].split(".", 1)
    stream_table = re.sub(r"_LANDING$", "_STREAM", table)
    if stream_table == table:
        stream_table = table + "_STREAM"
    pipeline["bronze_stream"] = f"{schema}.{stream_table}"

    pipeline["sp_bronze_to_silver"] = f"SILVER.SP_BRONZE_TO_SILVER_{pipeline_id}"
    pipeline["sp_dq_gate"] = f"SILVER.SP_DQ_GATE_{pipeline_id}"
    pipeline["sp_silver_to_gold"] = f"GOLD.SP_SILVER_TO_GOLD_{pipeline_id}"
    pipeline["root_task"] = f"ORCHESTRATION.{pipeline_id}_ROOT_TASK"
    pipeline["dq_gate_task"] = f"ORCHESTRATION.{pipeline_id}_DQ_GATE_TASK"
    pipeline["gold_merge_task"] = f"ORCHESTRATION.{pipeline_id}_GOLD_MERGE_TASK"
    return pipeline


def build_context(pipeline_row, fields, runtime):
    pipeline = build_pipeline_dict(pipeline_row)
    pipeline_id = pipeline["pipeline_id"]

    for f in fields:
        f.setdefault("pipeline_id", pipeline_id)
        # Trigger the PII/nullable assertion up front (avro_field also
        # enforces it per-call, but failing here gives one clear error per
        # pipeline instead of failing deep inside template rendering).
        if bool(f["is_pii"]) and not bool(f["is_nullable"]):
            avro_field(f)  # raises AssertionError with a descriptive message

    silver_fields = [
        f for f in fields
        if f["field_name"].lower() != "source_batch_id" and not f["is_pii"]
    ]
    gold_fields = silver_fields  # see RESOLVED AMBIGUITY note in module docstring
    bkey_lower = pipeline["business_key_column"].lower()
    gold_update_fields = [f for f in gold_fields if f["field_name"].lower() != bkey_lower]
    # source_batch_id is excluded here too: athena_reject.sql.j2 declares it
    # as a fixed lineage column (alongside source_partition/source_offset/
    # reject_code/reject_reason), so including it again via this loop would
    # emit a duplicate column definition in the Athena DDL.
    reject_fields = [
        f for f in fields
        if f["field_name"].lower() != "source_batch_id" and not f["is_pii"]
    ]

    has_client_id = any(f["field_name"].lower() == "client_id" for f in fields)
    first_date_field = next(
        (f["field_name"].upper() for f in fields if f["data_type"] == "DATE"), None
    )
    pipeline["has_client_id"] = has_client_id
    pipeline["silver_cluster_cols"] = ", ".join(
        c for c in [first_date_field, pipeline["business_key_column"]] if c
    )
    pipeline["gold_cluster_cols"] = ", ".join(
        c for c in [first_date_field, "CLIENT_ID" if has_client_id else pipeline["business_key_column"]] if c
    )

    return {
        "pipeline": pipeline,
        "fields": fields,
        "silver_fields": silver_fields,
        "gold_fields": gold_fields,
        "gold_update_fields": gold_update_fields,
        "reject_fields": reject_fields,
        "runtime": runtime,
        "generated_ts": datetime.now(timezone.utc).isoformat(),
        "generator_version": "1.0",
    }


def build_runtime_context():
    import os

    return {
        "schema_registry_url": os.environ.get("SCHEMA_REGISTRY_URL", "${SCHEMA_REGISTRY_URL}"),
        "snowflake_account_url": os.environ.get("SNOWFLAKE_ACCOUNT_URL", "${SNOWFLAKE_ACCOUNT_URL}"),
        "snowflake_service_user": os.environ.get("SNOWFLAKE_SERVICE_USER", "${SNOWFLAKE_SERVICE_USER}"),
        "kms_key_arn": os.environ.get("REJECTS_KMS_KEY_ARN", "${REJECTS_KMS_KEY_ARN}"),
    }


# --------------------------------------------------------------------------
# Rendering
# --------------------------------------------------------------------------

TEMPLATE_MANIFEST = [
    ("schema-registry/source.avsc.j2", "schema-registry/{pipeline_id}.source.avsc"),
    ("schema-registry/valid.avsc.j2", "schema-registry/{pipeline_id}.valid.avsc"),
    ("schema-registry/reject.avsc.j2", "schema-registry/{pipeline_id}.reject.avsc"),
    ("kafka-connect/templates/s3_source.json.j2", "kafka-connect/s3_source.json"),
    ("kafka-connect/templates/snowflake_sink.json.j2", "kafka-connect/snowflake_sink.json"),
    ("kafka-connect/templates/s3_reject_sink.json.j2", "kafka-connect/s3_reject_sink.json"),
    ("snowflake/templates/bronze.sql.j2", "snowflake/bronze.sql"),
    ("snowflake/templates/silver.sql.j2", "snowflake/silver.sql"),
    ("snowflake/templates/gold.sql.j2", "snowflake/gold.sql"),
    ("snowflake/templates/procs.sql.j2", "snowflake/procs.sql"),
    ("snowflake/templates/tasks.sql.j2", "snowflake/tasks.sql"),
    ("snowflake/templates/secured_view.sql.j2", "snowflake/secured_view.sql"),
    ("snowflake/templates/listing.sql.j2", "snowflake/listing.sql"),
    ("snowflake/templates/athena_reject.sql.j2", "snowflake/athena_reject.sql"),
    ("snowflake/templates/msk_acls.sh.j2", "snowflake/msk_acls.sh"),
]

# Snowflake-executable subset of the manifest above, in dependency order
# (procs before tasks; gold+policies before secured_view; secured_view
# before listing). athena_reject.sql and msk_acls.sh are deliberately
# excluded — they are Athena/Glue and shell-script artifacts, not Snowflake
# DDL, even though the first lives under snowflake/templates/ per the
# Section 14 deliverable grouping.
SNOWFLAKE_APPLY_ORDER = [
    "snowflake/bronze.sql",
    "snowflake/silver.sql",
    "snowflake/gold.sql",
    "snowflake/procs.sql",
    "snowflake/tasks.sql",
    "snowflake/secured_view.sql",
    "snowflake/listing.sql",
]

GOVERNANCE_APPLY_FILES = [
    "snowflake/governance/masking_policies.sql",
    "snowflake/governance/row_access_policies.sql",
    "snowflake/monitor/monitor_schema.sql",
]


def build_environment():
    env = Environment(
        loader=FileSystemLoader(str(REPO_ROOT)),
        undefined=StrictUndefined,
        trim_blocks=False,
        lstrip_blocks=False,
        keep_trailing_newline=True,
    )
    env.filters["avro_field"] = avro_field
    env.filters["tojson"] = lambda v: json.dumps(v)
    env.filters["snowflake_type"] = snowflake_type
    env.filters["col_ddl"] = col_ddl
    env.filters["bronze_extract"] = bronze_extract
    env.filters["athena_type"] = athena_type
    env.filters["masking_policy"] = masking_policy_for
    env.filters["pascal"] = pascal_case
    return env


def render_pipeline(env, context, output_dir):
    pipeline_id = context["pipeline"]["pipeline_id"]
    out_base = Path(output_dir) / pipeline_id
    written = []
    for tmpl_path, out_rel in TEMPLATE_MANIFEST:
        template = env.get_template(tmpl_path)
        rendered = template.render(**context)
        out_file = out_base / out_rel.format(pipeline_id=pipeline_id)
        out_file.parent.mkdir(parents=True, exist_ok=True)
        out_file.write_text(rendered, encoding="utf-8")
        written.append(out_file)
    return out_base, written


def split_sql_statements(sql_text):
    """Split a .sql file's text into individual statements on ';', ignoring
    semicolons inside '...'-quoted strings and $$...$$ dollar-quoted proc
    bodies (Snowflake's stored-procedure body delimiter).
    """
    statements, buf, in_dollar, in_str, i, n = [], [], False, False, 0, len(sql_text)
    while i < n:
        if not in_str and sql_text[i : i + 2] == "$$":
            in_dollar = not in_dollar
            buf.append("$$")
            i += 2
            continue
        c = sql_text[i]
        if not in_dollar and c == "'":
            in_str = not in_str
            buf.append(c)
            i += 1
            continue
        if not in_dollar and not in_str and c == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf = []
            i += 1
            continue
        buf.append(c)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def apply_sql_file(conn, path):
    text = Path(path).read_text(encoding="utf-8")
    cur = conn.cursor()
    count = 0
    for stmt in split_sql_statements(text):
        cur.execute(stmt)
        count += 1
    return count


def apply_static_governance(conn):
    for rel in GOVERNANCE_APPLY_FILES:
        n = apply_sql_file(conn, REPO_ROOT / rel)
        print(f"  applied {rel} ({n} statement(s))")


def apply_pipeline_ddl(conn, out_base):
    for rel in SNOWFLAKE_APPLY_ORDER:
        n = apply_sql_file(conn, out_base / rel)
        print(f"  applied {rel} ({n} statement(s))")


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="Render StreamVault Jinja2 templates per pipeline "
        "(and optionally execute the Snowflake DDL against a live account)."
    )
    sel = p.add_mutually_exclusive_group(required=True)
    sel.add_argument("--pipeline-id", help="Render exactly one pipeline_id.")
    sel.add_argument("--all", action="store_true", help="Render every active pipeline.")
    p.add_argument(
        "--business-area",
        help="Filter to one BUSINESS_AREA (combinable with --all; ignored with --pipeline-id).",
    )
    p.add_argument(
        "--output-dir", default=str(REPO_ROOT / "generated"),
        help="Directory to render into (default: ./generated).",
    )
    p.add_argument(
        "--apply", action="store_true",
        help="Execute the rendered Snowflake DDL against a live account "
        "(default is dry-run: render-to-disk only).",
    )
    p.add_argument(
        "--offline-seed-dir",
        help="Dev/test convenience: read pipeline_config_seed.sql and "
        "pipeline_schema_config_seed.sql from this directory instead of "
        "connecting to Snowflake (implies no --apply).",
    )
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    if args.offline_seed_dir and args.apply:
        print("ERROR: --apply requires a live Snowflake connection, not --offline-seed-dir.", file=sys.stderr)
        return 2

    env = build_environment()
    runtime = build_runtime_context()

    if args.offline_seed_dir:
        seed_dir = Path(args.offline_seed_dir)
        pipeline_rows = parse_seed_pipeline_config(
            seed_dir / "pipeline_config_seed.sql",
            pipeline_id=args.pipeline_id,
            business_area=args.business_area,
        )
        fields_by_pipeline = parse_seed_schema_config(seed_dir / "pipeline_schema_config_seed.sql")
        conn = None
    else:
        conn = get_snowflake_connection()
        pipeline_rows = fetch_pipeline_configs(
            conn, pipeline_id=args.pipeline_id, business_area=args.business_area
        )
        fields_by_pipeline = {
            row["pipeline_id"]: fetch_schema_fields(conn, row["pipeline_id"])
            for row in pipeline_rows
        }

    if not pipeline_rows:
        print("No active pipelines matched the given filters.", file=sys.stderr)
        return 1

    if args.apply:
        print("Applying static governance/monitor SQL...")
        apply_static_governance(conn)

    total_files = 0
    for row in pipeline_rows:
        pid = row["pipeline_id"]
        fields = fields_by_pipeline.get(pid, [])
        if not fields:
            print(f"WARNING: pipeline {pid} has no active CONFIG.PIPELINE_SCHEMA_CONFIG rows — skipping.", file=sys.stderr)
            continue
        context = build_context(row, fields, runtime)
        out_base, written = render_pipeline(env, context, args.output_dir)
        total_files += len(written)
        print(f"Rendered {pid}: {len(written)} file(s) -> {out_base}")
        if args.apply:
            apply_pipeline_ddl(conn, out_base)

    if conn is not None:
        conn.close()

    print(f"Done. {len(pipeline_rows)} pipeline(s), {total_files} file(s) written.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
