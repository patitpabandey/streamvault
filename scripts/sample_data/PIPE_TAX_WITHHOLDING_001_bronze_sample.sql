-- GENERATED sample data for PIPE_TAX_WITHHOLDING_001 — dev/demo only, do not run against prod.
-- Plants 5 valid record(s) into BRONZE.PIPE_TAX_WITHHOLDING_001_LANDING plus a BALANCED
-- MONITOR.BATCH_MANIFEST row, so the task DAG can be exercised without live Kafka.

INSERT INTO BRONZE.PIPE_TAX_WITHHOLDING_001_LANDING (RECORD_CONTENT, RECORD_METADATA)
SELECT PARSE_JSON(column1), PARSE_JSON(column2) FROM VALUES
  ('{"source_batch_id": "BATCH-20260708-TAX-001", "record_id": "REC-TAX-000001", "client_id": "CLI1001", "account_key": "ACC-100234", "tax_lot_id": "TAXLOT-2026-000001", "instrument_id": "US0378331005", "tax_jurisdiction": "US", "withholding_rate": 30.0, "gross_amount": 5000.0, "withholding_amount": 1500.0, "currency": "USD", "tax_year": 2026, "taxpayer_id": null, "last_update_tms": 1783490400000, "source_ts": 1783490400000, "pipeline_id": "PIPE_TAX_WITHHOLDING_001", "source_partition": 0, "source_offset": 0, "processing_ts": 1783505100000}', '{"partition": 0, "offset": 0}'),
  ('{"source_batch_id": "BATCH-20260708-TAX-001", "record_id": "REC-TAX-000002", "client_id": "CLI1002", "account_key": "ACC-100567", "tax_lot_id": "TAXLOT-2026-000002", "instrument_id": "GB0002634946", "tax_jurisdiction": "GB", "withholding_rate": 0.0, "gross_amount": 1200.0, "withholding_amount": 0.0, "currency": "GBP", "tax_year": 2026, "taxpayer_id": null, "last_update_tms": 1783490400000, "source_ts": 1783490400000, "pipeline_id": "PIPE_TAX_WITHHOLDING_001", "source_partition": 0, "source_offset": 1, "processing_ts": 1783505100000}', '{"partition": 0, "offset": 1}'),
  ('{"source_batch_id": "BATCH-20260708-TAX-001", "record_id": "REC-TAX-000003", "client_id": "CLI1003", "account_key": "ACC-100890", "tax_lot_id": "TAXLOT-2026-000003", "instrument_id": "SG1S04912345", "tax_jurisdiction": "SG", "withholding_rate": 10.0, "gross_amount": 3000.0, "withholding_amount": 300.0, "currency": "SGD", "tax_year": 2026, "taxpayer_id": null, "last_update_tms": 1783490400000, "source_ts": 1783490400000, "pipeline_id": "PIPE_TAX_WITHHOLDING_001", "source_partition": 0, "source_offset": 2, "processing_ts": 1783505100000}', '{"partition": 0, "offset": 2}'),
  ('{"source_batch_id": "BATCH-20260708-TAX-001", "record_id": "REC-TAX-000004", "client_id": "CLI1004", "account_key": "ACC-101023", "tax_lot_id": "TAXLOT-2026-000004", "instrument_id": "HK0700009022", "tax_jurisdiction": "HK", "withholding_rate": 0.0, "gross_amount": 2200.0, "withholding_amount": 0.0, "currency": "HKD", "tax_year": 2026, "taxpayer_id": null, "last_update_tms": 1783490400000, "source_ts": 1783490400000, "pipeline_id": "PIPE_TAX_WITHHOLDING_001", "source_partition": 0, "source_offset": 3, "processing_ts": 1783505100000}', '{"partition": 0, "offset": 3}'),
  ('{"source_batch_id": "BATCH-20260708-TAX-001", "record_id": "REC-TAX-000005", "client_id": "CLI1005", "account_key": "ACC-101288", "tax_lot_id": "TAXLOT-2026-000005", "instrument_id": "DE0007164600", "tax_jurisdiction": "DE", "withholding_rate": 26.375, "gross_amount": 900.0, "withholding_amount": 237.38, "currency": "EUR", "tax_year": 2026, "taxpayer_id": null, "last_update_tms": 1783490400000, "source_ts": 1783490400000, "pipeline_id": "PIPE_TAX_WITHHOLDING_001", "source_partition": 0, "source_offset": 4, "processing_ts": 1783505100000}', '{"partition": 0, "offset": 4}');

INSERT INTO MONITOR.BATCH_MANIFEST (PIPELINE_ID, SOURCE_BATCH_ID, EXPECTED_COUNT, STATUS)
VALUES ('PIPE_TAX_WITHHOLDING_001', 'BATCH-20260708-TAX-001', 6, 'BALANCED');

-- To run the task chain immediately instead of waiting for its SCHEDULE,
-- EXECUTE TASK on the root: Snowflake fires DQ_GATE_TASK and
-- GOLD_MERGE_TASK automatically once their AFTER-predecessor succeeds.
-- EXECUTE TASK ORCHESTRATION.PIPE_TAX_WITHHOLDING_001_ROOT_TASK;
