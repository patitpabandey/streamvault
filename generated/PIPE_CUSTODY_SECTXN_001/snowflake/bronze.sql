-- Bronze landing DDL for pipeline PIPE_CUSTODY_SECTXN_001
-- (Custody Security Transactions — Daily, business area CUSTODY_SECURITY_TXN).
-- Rendered by snowflake/dag-generator/dag_generator.py from CONFIG.PIPELINE_CONFIG.

CREATE SCHEMA IF NOT EXISTS BRONZE;

CREATE TABLE IF NOT EXISTS BRONZE.PIPE_CUSTODY_SECTXN_001_LANDING (
  RECORD_CONTENT   VARIANT,
  RECORD_METADATA  VARIANT,
  INGESTED_TS      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP
) DATA_RETENTION_TIME_IN_DAYS = 7
  COMMENT = 'Bronze landing for pipeline PIPE_CUSTODY_SECTXN_001 (Custody Security Transactions — Daily). Populated by the Snowflake Kafka Connector (Snowpipe Streaming) from topic streamvault.valid.pipe_custody_sectxn_001.';

CREATE STREAM IF NOT EXISTS BRONZE.PIPE_CUSTODY_SECTXN_001_STREAM
  ON TABLE BRONZE.PIPE_CUSTODY_SECTXN_001_LANDING APPEND_ONLY = TRUE
  COMMENT = 'Append-only stream feeding SILVER.SP_BRONZE_TO_SILVER_PIPE_CUSTODY_SECTXN_001 via ORCHESTRATION.PIPE_CUSTODY_SECTXN_001_ROOT_TASK.';

-- Defense-in-depth VARIANT masking: PII fields are already nulled by the
-- Preprocessor before produce (Section 1.1), so RECORD_CONTENT never carries
-- live PII in practice. This policy additionally fully redacts the raw
-- VARIANT from any role other than the ETL/compliance roles for ad-hoc
-- querying — see snowflake/governance/masking_policies.sql for the policy
-- body and the reasoning for why a whole-column (not path-level) mask is
-- used generically across 100+ differently-shaped pipelines.
ALTER TABLE BRONZE.PIPE_CUSTODY_SECTXN_001_LANDING MODIFY COLUMN RECORD_CONTENT
  SET MASKING POLICY GOVERNANCE.MASK_VARIANT_PII;
