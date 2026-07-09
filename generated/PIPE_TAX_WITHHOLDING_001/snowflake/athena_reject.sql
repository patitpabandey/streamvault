-- Athena reject table DDL for pipeline
-- PIPE_TAX_WITHHOLDING_001 (Tax Withholding Positions — Daily). Rendered by
-- dag_generator.py; run via Athena (Glue Catalog), not the Snowflake driver.

CREATE DATABASE IF NOT EXISTS streamvault_rejects;

CREATE EXTERNAL TABLE IF NOT EXISTS streamvault_rejects.pipe_tax_withholding_001_reject (
  pipeline_id string,
  source_batch_id string,
  source_partition int,
  source_offset bigint,
  reject_code string,
  reject_reason string,
  processing_ts bigint,
  record_id string,
  client_id string,
  account_key string,
  tax_lot_id string,
  instrument_id string,
  tax_jurisdiction string,
  withholding_rate double,
  gross_amount double,
  withholding_amount double,
  currency string,
  tax_year int,
  last_update_tms bigint,
  source_ts bigint
)
PARTITIONED BY (year string, month string, day string)
STORED AS PARQUET
LOCATION 's3://streamvault-rejects-prod/tax/rejects/pipeline_id=PIPE_TAX_WITHHOLDING_001/'
TBLPROPERTIES (
  'projection.enabled'='true',
  'projection.year.type'='integer','projection.year.range'='2024,2035',
  'projection.month.type'='integer','projection.month.range'='1,12','projection.month.digits'='2',
  'projection.day.type'='integer','projection.day.range'='1,31','projection.day.digits'='2',
  'storage.location.template'='s3://streamvault-rejects-prod/tax/rejects/pipeline_id=PIPE_TAX_WITHHOLDING_001/year=${year}/month=${month}/day=${day}'
);
