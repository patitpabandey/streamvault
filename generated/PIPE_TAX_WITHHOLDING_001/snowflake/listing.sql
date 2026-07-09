-- Share + Listing for pipeline PIPE_TAX_WITHHOLDING_001
-- (Tax Withholding Positions — Daily). Rendered by dag_generator.py.

CREATE SHARE IF NOT EXISTS PIPE_TAX_WITHHOLDING_001_SHARE;
GRANT USAGE ON DATABASE STREAMVAULT TO SHARE PIPE_TAX_WITHHOLDING_001_SHARE;
GRANT USAGE ON SCHEMA SECURED TO SHARE PIPE_TAX_WITHHOLDING_001_SHARE;
GRANT SELECT ON VIEW SECURED.PIPE_TAX_WITHHOLDING_001_VIEW TO SHARE PIPE_TAX_WITHHOLDING_001_SHARE;

CREATE OR REPLACE EXTERNAL LISTING PIPE_TAX_WITHHOLDING_001_LISTING
  SHARE PIPE_TAX_WITHHOLDING_001_SHARE AS
$$
title: "Tax Withholding Positions — Daily"
description: "Auto-generated listing for TAX pipeline PIPE_TAX_WITHHOLDING_001. Current state per TAX_LOT_ID, refreshed via the Bronze -> Silver -> DQ Gate -> Gold task DAG."
listing_terms:
  type: "OFFLINE"
targets:
  accounts: ["CLIENTACCT3"]
auto_fulfillment:
  refresh_type: "SUB_DATABASE"
  refresh_schedule: "10 MINUTE"
$$ PUBLISH = TRUE;
-- Consumer side: the client creates a database from the listing and queries
-- SECURED.PIPE_TAX_WITHHOLDING_001_VIEW. GOVERNANCE.CLIENT_ROW_POLICY (see
-- secured_view.sql.j2) limits them to their own CLIENT_ID rows.
