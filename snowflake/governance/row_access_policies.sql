-- .
-- Row access policy, defined once and attached per pipeline's Gold table by
-- snowflake/templates/secured_view.sql.j2 (Section 9.6). Exact body per the
-- README, referenced verbatim by name (GOVERNANCE.CLIENT_ROW_POLICY) from
-- every generated secured_view.sql.

CREATE SCHEMA IF NOT EXISTS GOVERNANCE;

CREATE OR REPLACE ROW ACCESS POLICY GOVERNANCE.CLIENT_ROW_POLICY
AS (client_id VARCHAR) RETURNS BOOLEAN ->
  client_id = CURRENT_ACCOUNT_NAME()   -- mapped per consumer account
  OR CURRENT_ROLE() IN ('STREAMVAULT_ADMIN');
