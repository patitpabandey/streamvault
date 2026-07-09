-- Operational field-spec cache. Synced nightly from AWS DataZone (the governed
-- master — see datazone-sync/sync.py). The Preprocessor reads ONLY this table
-- at runtime; it never calls DataZone directly.
--
-- Every field of every pipeline's source record is one row here. This table is
-- also the single source of truth that dag_generator.py loops over to render:
--   * Avro schemas (schema-registry/*.avsc.j2)      -> field name + avro_type()
--   * Snowflake Bronze/Silver/Gold DDL (snowflake/templates/*.sql.j2) -> field name + snowflake_type()
--   * PII stripping list (Preprocessor PIIFilter, via PipelineSchemaCache)
--   * CDE tagging for BCBS 239 lineage
--
-- data_type is the StreamVault canonical type; avro_type()/snowflake_type() in
-- dag_generator.py map it to the wire/warehouse type. Keeping one canonical
-- type per field (rather than separate avro/snowflake type columns) is what
-- lets the same field-set drive every generated artifact without drifting.

CREATE SCHEMA IF NOT EXISTS CONFIG;

CREATE TABLE IF NOT EXISTS CONFIG.PIPELINE_SCHEMA_CONFIG (
  PIPELINE_ID       VARCHAR(64)   NOT NULL,
  FIELD_NAME        VARCHAR(256)  NOT NULL,
  FIELD_ORDER       NUMBER        NOT NULL,
  DATA_TYPE         VARCHAR(32)   NOT NULL, -- STRING|INT|LONG|DOUBLE|BOOLEAN|DATE|TIMESTAMP
  IS_NULLABLE       BOOLEAN       DEFAULT TRUE,
  IS_PII            BOOLEAN       DEFAULT FALSE,
  IS_CDE            BOOLEAN       DEFAULT FALSE,
  IS_BUSINESS_KEY   BOOLEAN       DEFAULT FALSE, -- convenience flag; must match pipeline_config.business_key_column
  MAX_LENGTH        NUMBER,
  MIN_VALUE         NUMBER,
  MAX_VALUE         NUMBER,
  ALLOWED_VALUES    VARCHAR(2000), -- comma-separated allow-list, e.g. branch_id / country_code domains
  CATALOG_VERSION   VARCHAR(32)   NOT NULL,
  EFFECTIVE_FROM    DATE          NOT NULL,
  EFFECTIVE_TO      DATE,          -- NULL = active
  PRIMARY KEY (PIPELINE_ID, FIELD_NAME, EFFECTIVE_FROM)
);

COMMENT ON TABLE CONFIG.PIPELINE_SCHEMA_CONFIG IS
  'Field-level metadata cache, nightly sync from DataZone. Drives Avro schema generation, Snowflake DDL generation, PII stripping, CDE tagging, and inbound validation (nullability/type/range/allow-list) for every pipeline.';
