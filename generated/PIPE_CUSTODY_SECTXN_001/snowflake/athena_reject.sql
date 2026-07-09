-- Athena reject table DDL for pipeline
-- PIPE_CUSTODY_SECTXN_001 (Custody Security Transactions — Daily). Rendered by
-- dag_generator.py; run via Athena (Glue Catalog), not the Snowflake driver.

CREATE DATABASE IF NOT EXISTS streamvault_rejects;

CREATE EXTERNAL TABLE IF NOT EXISTS streamvault_rejects.pipe_custody_sectxn_001_reject (
  pipeline_id string,
  source_batch_id string,
  source_partition int,
  source_offset bigint,
  reject_code string,
  reject_reason string,
  processing_ts bigint,
  record_id string,
  branch_id string,
  client_id string,
  account_key string,
  transaction_id string,
  instrument_id string,
  trade_type string,
  quantity double,
  trade_price double,
  trade_date date,
  settlement_date date,
  currency string,
  counterparty_id string,
  last_update_tms bigint,
  source_ts bigint
)
PARTITIONED BY (year string, month string, day string)
STORED AS PARQUET
LOCATION 's3://streamvault-rejects-prod/custody_security_txn/rejects/pipeline_id=PIPE_CUSTODY_SECTXN_001/'
TBLPROPERTIES (
  'projection.enabled'='true',
  'projection.year.type'='integer','projection.year.range'='2024,2035',
  'projection.month.type'='integer','projection.month.range'='1,12','projection.month.digits'='2',
  'projection.day.type'='integer','projection.day.range'='1,31','projection.day.digits'='2',
  'storage.location.template'='s3://streamvault-rejects-prod/custody_security_txn/rejects/pipeline_id=PIPE_CUSTODY_SECTXN_001/year=${year}/month=${month}/day=${day}'
);
