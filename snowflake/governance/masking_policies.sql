-- .
-- Governance masking policies, applied generically across all 100+ pipelines
-- (never one per pipeline — policy bodies are pipeline-agnostic; only the
-- ALTER TABLE/VIEW ... SET MASKING POLICY attachment is per-pipeline, see
-- snowflake/templates/bronze.sql.j2 and secured_view.sql.j2).
--
-- Privileged-role allowlist is shared across every policy below. Extend
-- PRIVILEGED_ROLES in one place if the allowlist ever needs to grow.

CREATE SCHEMA IF NOT EXISTS GOVERNANCE;

-- MASK_VARIANT_PII — applied to BRONZE.<pipeline>_LANDING.RECORD_CONTENT
-- (Section 9.2). PII fields inside the VARIANT are already nulled by the
-- Preprocessor before produce (Section 1.1 hard constraint) — this policy is
-- defense-in-depth against exposure of the raw Bronze payload to ad-hoc,
-- non-privileged interactive queries. Snowflake masking policies operate at
-- column granularity, not JSON-path granularity, and the set of PII field
-- names differs per pipeline (config-driven via
-- CONFIG.PIPELINE_SCHEMA_CONFIG.is_pii) — a single static policy cannot
-- selectively null specific keys inside an arbitrary VARIANT without
-- hardcoding field names per business area, which would break the
-- config-driven/zero-code-change model (Section 1.1: "100+ production
-- pipelines — everything is config-driven"). We therefore fully redact the
-- VARIANT for any role outside the allowlist; stored procedures that run
-- EXECUTE AS OWNER (SP_BRONZE_TO_SILVER_<id>) are unaffected by masking
-- policies on the invoking session's role, so the Bronze -> Silver flatten
-- still sees real values.
CREATE OR REPLACE MASKING POLICY GOVERNANCE.MASK_VARIANT_PII AS (val VARIANT) RETURNS VARIANT ->
  CASE
    WHEN CURRENT_ROLE() IN ('STREAMVAULT_ADMIN', 'STREAMVAULT_COMPLIANCE', 'STREAMVAULT_ETL_SERVICE') THEN val
    ELSE NULL
  END;

-- MASK_FINANCIAL_VALUE — Section 9.6's named example, kept verbatim since
-- other templates reference it by exact name. Applied to any NUMBER-typed
-- CDE column (canonical INT/LONG/DOUBLE -> Snowflake NUMBER(*)) in a
-- secured view; Snowflake matches masking policies by base type, so one
-- NUMBER-typed policy covers NUMBER(10,0), NUMBER(19,0) and NUMBER(20,6)
-- alike.
CREATE OR REPLACE MASKING POLICY GOVERNANCE.MASK_FINANCIAL_VALUE AS (val NUMBER) RETURNS NUMBER ->
  CASE
    WHEN CURRENT_ROLE() IN ('STREAMVAULT_ADMIN', 'STREAMVAULT_COMPLIANCE') THEN val
    ELSE NULL
  END;

-- MASK_STRING_VALUE — VARCHAR-typed CDE columns (e.g. tax_jurisdiction,
-- fee_type, tax_lot_id).
CREATE OR REPLACE MASKING POLICY GOVERNANCE.MASK_STRING_VALUE AS (val VARCHAR) RETURNS VARCHAR ->
  CASE
    WHEN CURRENT_ROLE() IN ('STREAMVAULT_ADMIN', 'STREAMVAULT_COMPLIANCE') THEN val
    ELSE '***MASKED***'
  END;

-- MASK_DATE_VALUE — DATE-typed CDE columns, for future pipelines (none in
-- the current seed set flag a DATE field as CDE, but the type contract
-- must stay complete since is_cde can be set on any data_type).
CREATE OR REPLACE MASKING POLICY GOVERNANCE.MASK_DATE_VALUE AS (val DATE) RETURNS DATE ->
  CASE
    WHEN CURRENT_ROLE() IN ('STREAMVAULT_ADMIN', 'STREAMVAULT_COMPLIANCE') THEN val
    ELSE NULL
  END;

-- MASK_BOOLEAN_VALUE — BOOLEAN-typed CDE columns, completeness only (a
-- masked boolean reveals little on its own, but the type contract must
-- still cover it).
CREATE OR REPLACE MASKING POLICY GOVERNANCE.MASK_BOOLEAN_VALUE AS (val BOOLEAN) RETURNS BOOLEAN ->
  CASE
    WHEN CURRENT_ROLE() IN ('STREAMVAULT_ADMIN', 'STREAMVAULT_COMPLIANCE') THEN val
    ELSE NULL
  END;

-- MASK_TIMESTAMP_VALUE — TIMESTAMP_NTZ-typed CDE columns, completeness only.
CREATE OR REPLACE MASKING POLICY GOVERNANCE.MASK_TIMESTAMP_VALUE AS (val TIMESTAMP_NTZ) RETURNS TIMESTAMP_NTZ ->
  CASE
    WHEN CURRENT_ROLE() IN ('STREAMVAULT_ADMIN', 'STREAMVAULT_COMPLIANCE') THEN val
    ELSE NULL
  END;
