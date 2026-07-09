-- StreamVault master pipeline registry. One row per pipeline; adding a pipeline
-- is an INSERT here (+ a pipeline_schema_config field set) followed by
-- dag_generator.py — never a code change.
-- Lives in Snowflake, schema CONFIG. Read by:
--   * Preprocessor at startup (JDBC, filtered to its GROUP_NAME)
--   * dag_generator.py (Snowflake python connector) to render all templates
--   * scripts/deploy_pipeline.sh / replay_batch.sh

CREATE SCHEMA IF NOT EXISTS CONFIG;

CREATE TABLE IF NOT EXISTS CONFIG.PIPELINE_CONFIG (
  PIPELINE_ID              VARCHAR(64)   NOT NULL PRIMARY KEY,
  PIPELINE_NAME            VARCHAR(256)  NOT NULL,
  BUSINESS_AREA            VARCHAR(64)   NOT NULL, -- CUSTODY_POSITION|CUSTODY_SECURITY_TXN|CUSTODY_CASH_TXN|BILLING|TAX|...
  PIPELINE_GROUP           VARCHAR(64)   NOT NULL, -- platinum|standard-a|standard-b
  SOURCE_TOPIC             VARCHAR(256)  NOT NULL,
  VALID_TOPIC              VARCHAR(256)  NOT NULL,
  REJECT_TOPIC             VARCHAR(256)  NOT NULL,
  DLQ_TOPIC                VARCHAR(256)  NOT NULL,
  SOURCE_SCHEMA_SUBJECT    VARCHAR(256)  NOT NULL,
  VALID_SCHEMA_SUBJECT     VARCHAR(256)  NOT NULL,
  REJECT_SCHEMA_SUBJECT    VARCHAR(256)  NOT NULL,
  BUSINESS_KEY_COLUMN      VARCHAR(256)  NOT NULL, -- Gold MERGE key (single column)
  SOURCE_PARTITION_COUNT   NUMBER(4)     DEFAULT 12, -- 24-48 for high volume
  BRONZE_TABLE             VARCHAR(256)  NOT NULL,
  SILVER_TABLE             VARCHAR(256)  NOT NULL,
  GOLD_TABLE               VARCHAR(256)  NOT NULL,
  SECURED_VIEW_NAME        VARCHAR(256)  NOT NULL,
  LISTING_NAME             VARCHAR(256)  NOT NULL, -- Snowflake Listing per pipeline
  CLIENT_ACCOUNT_LOCATOR   VARCHAR(256), -- consumer Snowflake account for listing
  REJECT_S3_PREFIX         VARCHAR(512)  NOT NULL,
  CLIENT_TIER              VARCHAR(32)   NOT NULL, -- PLATINUM|GOLD|STANDARD
  VOLUME_STDDEV_THRESHOLD  NUMBER(5,2)   DEFAULT 3.0, -- 2.0 for PLATINUM
  VOLUME_LOOKBACK_DAYS     NUMBER(4)     DEFAULT 30,
  MAX_RETRY_ATTEMPTS       NUMBER(4)     DEFAULT 3,
  RETRY_BACKOFF_MS         NUMBER(8)     DEFAULT 1000,
  PRODUCER_TIMEOUT_MS      NUMBER(8)     DEFAULT 30000,
  DATAZONE_ASSET_ID        VARCHAR(256),
  DATA_CONTRACT_REF        VARCHAR(256),
  SLA_SECONDS              NUMBER(6)     DEFAULT 120, -- streaming default (2 min); batch pipelines set a larger value, see INGESTION_MODE
  INGESTION_MODE           VARCHAR(16)   NOT NULL DEFAULT 'STREAMING'
                              CHECK (INGESTION_MODE IN ('STREAMING', 'BATCH')), -- not enforced by Snowflake, documentation-only
  BATCH_SCHEDULE_CRON      VARCHAR(64), -- required when INGESTION_MODE='BATCH', e.g. 'USING CRON 0 6 * * * UTC'; NULL for STREAMING (ROOT_TASK runs on SCHEDULE = '1 MINUTE' instead)
  ACTIVE                   BOOLEAN       DEFAULT TRUE,
  CREATED_TS               TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP,
  UPDATED_TS               TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE CONFIG.PIPELINE_CONFIG IS
  'Master control table — 100+ rows, one per pipeline. Everything downstream (topics, ACLs, schemas, Snowflake DDL, connectors, k8s) is templated from this table plus CONFIG.PIPELINE_SCHEMA_CONFIG. Zero code changes to add a pipeline.';
