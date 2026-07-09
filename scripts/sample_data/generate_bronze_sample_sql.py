"""
scripts/sample_data/generate_bronze_sample_sql.py

Dev/demo convenience: emits SQL that plants the SAME dummy records used by
generate_sample_s3_data.py directly into BRONZE + MONITOR.BATCH_MANIFEST, as
if the Preprocessor, the Snowflake Sink Kafka Connector, and the Topic
Monitor's reconciliation had already run — so the generated task DAG
(ROOT_TASK -> DQ_GATE_TASK -> GOLD_MERGE_TASK) can be exercised end-to-end
against a real Snowflake account without standing up live MSK/Kafka Connect.

Only the 5 VALID records per batch are inserted into Bronze (the 6th,
intentionally-invalid record in each batch never reaches Bronze in real
life — the Preprocessor routes it to the reject topic -> S3 reject sink ->
Athena instead). MONITOR.BATCH_MANIFEST is still seeded with
EXPECTED_COUNT=6 and STATUS='BALANCED', matching what the Topic Monitor
would have computed once source_count(6) = valid_count(5) + reject_count(1).

PII fields (is_pii=TRUE in CONFIG.PIPELINE_SCHEMA_CONFIG) are nulled in the
RECORD_CONTENT here, mirroring what the Preprocessor's PIIFilter does before
a record is ever produced to the valid topic (PIPE_TAX_WITHHOLDING_001's
taxpayer_id never reaches Bronze in practice either).

Run with the repo's Python:
    python scripts/sample_data/generate_bronze_sample_sql.py
"""

import json
import sys
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from generate_sample_s3_data import SECTXN_RECORDS, TAX_RECORDS  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = REPO_ROOT / "scripts" / "sample_data"

# field_name -> True for fields the Preprocessor nulls before produce
# (CONFIG.PIPELINE_SCHEMA_CONFIG.IS_PII=TRUE). Kept in sync by hand with
# config/seed/pipeline_schema_config_seed.sql; both pipelines have exactly
# zero-or-one PII field today.
PII_FIELDS = {
    "PIPE_CUSTODY_SECTXN_001": set(),
    "PIPE_TAX_WITHHOLDING_001": {"taxpayer_id"},
}

ENVELOPE_FIELDS = {"pipeline_id", "source_batch_id", "source_partition", "source_offset", "processing_ts"}


def json_default(value):
    # DATE fields: bronze_extract() casts RECORD_CONTENT:field::DATE directly,
    # so a plain ISO date string ('2026-07-08') is what Bronze -> Silver
    # expects here.
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def build_valid_envelope(pipeline_id, record, partition, offset, processing_ts_ms):
    envelope = {}
    for field_name, value in record.items():
        if field_name in PII_FIELDS[pipeline_id]:
            value = None
        # TIMESTAMP fields: bronze_extract() does
        # TO_TIMESTAMP_NTZ(RECORD_CONTENT:field::NUMBER / 1000) — the VARIANT
        # must carry epoch-millis, matching the Avro long/timestamp-millis
        # wire format, not an ISO string.
        if isinstance(value, datetime):
            value = int(value.timestamp() * 1000)
        envelope[field_name] = value
    envelope["pipeline_id"] = pipeline_id
    envelope["source_partition"] = partition
    envelope["source_offset"] = offset
    envelope["processing_ts"] = processing_ts_ms
    return envelope


def sql_literal(obj):
    return "'" + json.dumps(obj, default=json_default).replace("'", "''") + "'"


def generate(pipeline_id, bronze_table, records, expected_count):
    valid_records = [r for r in records if not is_invalid(pipeline_id, r)]

    lines = [
        f"-- GENERATED sample data for {pipeline_id} — dev/demo only, do not run against prod.",
        f"-- Plants {len(valid_records)} valid record(s) into {bronze_table} plus a BALANCED",
        "-- MONITOR.BATCH_MANIFEST row, so the task DAG can be exercised without live Kafka.",
        "",
        f"INSERT INTO {bronze_table} (RECORD_CONTENT, RECORD_METADATA)",
        "SELECT PARSE_JSON(column1), PARSE_JSON(column2) FROM VALUES",
    ]
    row_sql = []
    for i, record in enumerate(valid_records):
        envelope = build_valid_envelope(
            pipeline_id, record, partition=0, offset=i,
            processing_ts_ms=int(datetime(2026, 7, 8, 6, 5, 0).timestamp() * 1000),
        )
        metadata = {"partition": 0, "offset": i}
        row_sql.append(f"  ({sql_literal(envelope)}, {sql_literal(metadata)})")
    lines.append(",\n".join(row_sql) + ";")
    lines.append("")

    source_batch_id = valid_records[0]["source_batch_id"]
    lines.append(
        "INSERT INTO MONITOR.BATCH_MANIFEST (PIPELINE_ID, SOURCE_BATCH_ID, EXPECTED_COUNT, STATUS)\n"
        f"VALUES ('{pipeline_id}', '{source_batch_id}', {expected_count}, 'BALANCED');"
    )
    lines.append("")
    lines.append(
        "-- To run the task chain immediately instead of waiting for its SCHEDULE,\n"
        "-- EXECUTE TASK on the root: Snowflake fires DQ_GATE_TASK and\n"
        "-- GOLD_MERGE_TASK automatically once their AFTER-predecessor succeeds.\n"
        f"-- EXECUTE TASK ORCHESTRATION.{pipeline_id}_ROOT_TASK;"
    )

    out_path = OUT_DIR / f"{pipeline_id}_bronze_sample.sql"
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"Wrote {out_path}")


def is_invalid(pipeline_id, record):
    if pipeline_id == "PIPE_CUSTODY_SECTXN_001":
        return record["trade_type"] == "SHORT"
    if pipeline_id == "PIPE_TAX_WITHHOLDING_001":
        return record["withholding_rate"] > 100
    return False


def main():
    generate("PIPE_CUSTODY_SECTXN_001", "BRONZE.PIPE_CUSTODY_SECTXN_001_LANDING",
              SECTXN_RECORDS, expected_count=len(SECTXN_RECORDS))
    generate("PIPE_TAX_WITHHOLDING_001", "BRONZE.PIPE_TAX_WITHHOLDING_001_LANDING",
              TAX_RECORDS, expected_count=len(TAX_RECORDS))


if __name__ == "__main__":
    main()
