"""
scripts/sample_data/generate_sample_s3_data.py

Dev/demo convenience: writes realistic dummy source records as real .avro
files (via fastavro, against the actual rendered source schema in
generated/<pipeline_id>/schema-registry/) plus a matching manifest.json, laid
out exactly like the source system would land them in S3:

    s3://streamvault-lake-prod/<business_area_lower>/raw/<pipeline_id>/<YYYY-MM-DD>/<source_batch_id>/*.avro
    s3://streamvault-lake-prod/<business_area_lower>/raw/<pipeline_id>/<YYYY-MM-DD>/<source_batch_id>/manifest.json

(matches the S3 raw prefix convention in dag_generator.py's module docstring
and the lineage.path[0] entries in docs/data-contracts/*.yaml). manifest.json
is written last, as the batch-open commit signal lambda/manifest_watcher.py
reacts to.

Each batch below intentionally includes 5 valid records + 1 record that will
fail a Preprocessor validator (METADATA_VALIDATION_FAILED), so the sample
data exercises both the valid and reject paths. expected_count in the
manifest is the total record count (5 + 1 = 6) — the Topic Monitor's
BALANCED check is source_count = valid_count + reject_count = expected_count.

Run with the repo's Python (needs fastavro):
    python scripts/sample_data/generate_sample_s3_data.py
"""

import json
import os
from datetime import date, datetime, timezone
from pathlib import Path

from fastavro import parse_schema, writer

REPO_ROOT = Path(__file__).resolve().parents[2]
OUT_ROOT = REPO_ROOT / "sample-data"

BATCH_DATE = "2026-07-08"
NOW = datetime(2026, 7, 8, 6, 0, 0, tzinfo=timezone.utc)


def load_schema(pipeline_id):
    path = REPO_ROOT / "generated" / pipeline_id / "schema-registry" / f"{pipeline_id}.source.avsc"
    with open(path, "r", encoding="utf-8") as f:
        return parse_schema(json.load(f))


def write_batch(pipeline_id, business_area_lower, source_batch_id, records, source_system):
    schema = load_schema(pipeline_id)
    batch_dir = OUT_ROOT / business_area_lower / "raw" / pipeline_id / BATCH_DATE / source_batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)

    avro_path = batch_dir / "data-0001.avro"
    with open(avro_path, "wb") as f:
        writer(f, schema, records)

    manifest = {
        "pipeline_id": pipeline_id,
        "source_batch_id": source_batch_id,
        "expected_count": len(records),
        "batch_open_ts": NOW.isoformat(),
        "batch_close_ts": NOW.isoformat(),
        "schema_version": "v1",
        "source_system": source_system,
    }
    manifest_path = batch_dir / "manifest.json"
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)

    print(f"Wrote {len(records)} record(s) -> {avro_path}")
    print(f"Wrote manifest             -> {manifest_path}")
    return batch_dir


# ---------------------------------------------------------------------------
# Flow 1: PIPE_CUSTODY_SECTXN_001 — streaming, standard-a, PLATINUM-adjacent
# custody client. 5 valid + 1 invalid (trade_type='SHORT', not in BUY,SELL).
# ---------------------------------------------------------------------------
SECTXN_RECORDS = [
    dict(source_batch_id="BATCH-20260708-SECTXN-001", record_id="REC-SECTXN-000001",
         branch_id="NYC", client_id="CLI1001", account_key="ACC-100234",
         transaction_id="TXN-SEC-000001", instrument_id="US0378331005",
         trade_type="BUY", quantity=500.0, trade_price=189.32,
         trade_date=date(2026, 7, 6), settlement_date=date(2026, 7, 8),
         currency="USD", counterparty_id="CP-GS-001",
         last_update_tms=NOW, source_ts=NOW),
    dict(source_batch_id="BATCH-20260708-SECTXN-001", record_id="REC-SECTXN-000002",
         branch_id="LON", client_id="CLI1002", account_key="ACC-100567",
         transaction_id="TXN-SEC-000002", instrument_id="GB0002634946",
         trade_type="SELL", quantity=1200.0, trade_price=12.45,
         trade_date=date(2026, 7, 7), settlement_date=date(2026, 7, 9),
         currency="GBP", counterparty_id=None,
         last_update_tms=NOW, source_ts=NOW),
    dict(source_batch_id="BATCH-20260708-SECTXN-001", record_id="REC-SECTXN-000003",
         branch_id="SGP", client_id="CLI1003", account_key="ACC-100890",
         transaction_id="TXN-SEC-000003", instrument_id="SG1S04912345",
         trade_type="BUY", quantity=3000.0, trade_price=2.15,
         trade_date=date(2026, 7, 6), settlement_date=date(2026, 7, 8),
         currency="SGD", counterparty_id="CP-DBS-014",
         last_update_tms=NOW, source_ts=NOW),
    dict(source_batch_id="BATCH-20260708-SECTXN-001", record_id="REC-SECTXN-000004",
         branch_id="HKG", client_id="CLI1004", account_key="ACC-101023",
         transaction_id="TXN-SEC-000004", instrument_id="HK0700009022",
         trade_type="SELL", quantity=800.0, trade_price=310.5,
         trade_date=date(2026, 7, 5), settlement_date=date(2026, 7, 7),
         currency="HKD", counterparty_id="CP-HSBC-077",
         last_update_tms=NOW, source_ts=NOW),
    dict(source_batch_id="BATCH-20260708-SECTXN-001", record_id="REC-SECTXN-000005",
         branch_id="FRA", client_id="CLI1005", account_key="ACC-101288",
         transaction_id="TXN-SEC-000005", instrument_id="DE0007164600",
         trade_type="BUY", quantity=150.0, trade_price=168.9,
         trade_date=date(2026, 7, 7), settlement_date=date(2026, 7, 9),
         currency="EUR", counterparty_id=None,
         last_update_tms=NOW, source_ts=NOW),
    # INVALID: trade_type 'SHORT' is not in the allowed_values list
    # (BUY,SELL) for PIPE_CUSTODY_SECTXN_001.trade_type -> MetadataValidator
    # rejects with METADATA_VALIDATION_FAILED, record routed to reject topic.
    dict(source_batch_id="BATCH-20260708-SECTXN-001", record_id="REC-SECTXN-000006",
         branch_id="NYC", client_id="CLI1001", account_key="ACC-100234",
         transaction_id="TXN-SEC-000006", instrument_id="US0378331005",
         trade_type="SHORT", quantity=100.0, trade_price=189.5,
         trade_date=date(2026, 7, 8), settlement_date=date(2026, 7, 10),
         currency="USD", counterparty_id="CP-GS-001",
         last_update_tms=NOW, source_ts=NOW),
]

# ---------------------------------------------------------------------------
# Flow 2: PIPE_TAX_WITHHOLDING_001 — batch, standard-b. 5 valid + 1 invalid
# (withholding_rate=150.0, exceeds max_value=100).
# ---------------------------------------------------------------------------
TAX_RECORDS = [
    dict(source_batch_id="BATCH-20260708-TAX-001", record_id="REC-TAX-000001",
         client_id="CLI1001", account_key="ACC-100234", tax_lot_id="TAXLOT-2026-000001",
         instrument_id="US0378331005", tax_jurisdiction="US",
         withholding_rate=30.0, gross_amount=5000.00, withholding_amount=1500.00,
         currency="USD", tax_year=2026, taxpayer_id="TIN-US-88213",
         last_update_tms=NOW, source_ts=NOW),
    dict(source_batch_id="BATCH-20260708-TAX-001", record_id="REC-TAX-000002",
         client_id="CLI1002", account_key="ACC-100567", tax_lot_id="TAXLOT-2026-000002",
         instrument_id="GB0002634946", tax_jurisdiction="GB",
         withholding_rate=0.0, gross_amount=1200.00, withholding_amount=0.00,
         currency="GBP", tax_year=2026, taxpayer_id=None,
         last_update_tms=NOW, source_ts=NOW),
    dict(source_batch_id="BATCH-20260708-TAX-001", record_id="REC-TAX-000003",
         client_id="CLI1003", account_key="ACC-100890", tax_lot_id="TAXLOT-2026-000003",
         instrument_id="SG1S04912345", tax_jurisdiction="SG",
         withholding_rate=10.0, gross_amount=3000.00, withholding_amount=300.00,
         currency="SGD", tax_year=2026, taxpayer_id="TIN-SG-55210",
         last_update_tms=NOW, source_ts=NOW),
    dict(source_batch_id="BATCH-20260708-TAX-001", record_id="REC-TAX-000004",
         client_id="CLI1004", account_key="ACC-101023", tax_lot_id="TAXLOT-2026-000004",
         instrument_id="HK0700009022", tax_jurisdiction="HK",
         withholding_rate=0.0, gross_amount=2200.00, withholding_amount=0.00,
         currency="HKD", tax_year=2026, taxpayer_id=None,
         last_update_tms=NOW, source_ts=NOW),
    dict(source_batch_id="BATCH-20260708-TAX-001", record_id="REC-TAX-000005",
         client_id="CLI1005", account_key="ACC-101288", tax_lot_id="TAXLOT-2026-000005",
         instrument_id="DE0007164600", tax_jurisdiction="DE",
         withholding_rate=26.375, gross_amount=900.00, withholding_amount=237.38,
         currency="EUR", tax_year=2026, taxpayer_id="TIN-DE-99871",
         last_update_tms=NOW, source_ts=NOW),
    # INVALID: withholding_rate=150.0 exceeds max_value=100 for
    # PIPE_TAX_WITHHOLDING_001.withholding_rate -> MetadataValidator rejects
    # with METADATA_VALIDATION_FAILED, record routed to reject topic.
    dict(source_batch_id="BATCH-20260708-TAX-001", record_id="REC-TAX-000006",
         client_id="CLI1001", account_key="ACC-100234", tax_lot_id="TAXLOT-2026-000006",
         instrument_id="US0378331005", tax_jurisdiction="US",
         withholding_rate=150.0, gross_amount=4000.00, withholding_amount=6000.00,
         currency="USD", tax_year=2026, taxpayer_id="TIN-US-88213",
         last_update_tms=NOW, source_ts=NOW),
]


def main():
    write_batch(
        pipeline_id="PIPE_CUSTODY_SECTXN_001",
        business_area_lower="custody_security_txn",
        source_batch_id="BATCH-20260708-SECTXN-001",
        records=SECTXN_RECORDS,
        source_system="CUSTODY_SECTXN_SRC",
    )
    write_batch(
        pipeline_id="PIPE_TAX_WITHHOLDING_001",
        business_area_lower="tax",
        source_batch_id="BATCH-20260708-TAX-001",
        records=TAX_RECORDS,
        source_system="TAX_WITHHOLDING_SRC",
    )


if __name__ == "__main__":
    main()
