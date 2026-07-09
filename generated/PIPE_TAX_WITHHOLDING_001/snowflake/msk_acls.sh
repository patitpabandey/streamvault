#!/usr/bin/env bash
# MSK ACL grants for pipeline PIPE_TAX_WITHHOLDING_001
# (Tax Withholding Positions — Daily). Rendered by dag_generator.py from
# CONFIG.PIPELINE_CONFIG. Run against the MSK cluster's admin listener
# (mTLS) — see Section 5.2.
set -euo pipefail

BOOTSTRAP="${MSK_BOOTSTRAP_BROKERS:?set MSK_BOOTSTRAP_BROKERS}"
COMMAND_CONFIG="${MSK_ADMIN_CLIENT_PROPERTIES:?set MSK_ADMIN_CLIENT_PROPERTIES (path to an mTLS admin principal's client.properties)}"

acl() {
  kafka-acls --bootstrap-server "$BOOTSTRAP" --command-config "$COMMAND_CONFIG" --add "$@"
}

# --- Preprocessor service account: READ on source, WRITE on valid/reject/dlq/alerts ---
acl --allow-principal User:StreamVaultPreprocessor --operation READ  --topic streamvault.source.pipe_tax_withholding_001
acl --allow-principal User:StreamVaultPreprocessor --operation WRITE --topic streamvault.valid.pipe_tax_withholding_001
acl --allow-principal User:StreamVaultPreprocessor --operation WRITE --topic streamvault.reject.pipe_tax_withholding_001
acl --allow-principal User:StreamVaultPreprocessor --operation WRITE --topic streamvault.dlq.pipe_tax_withholding_001
acl --allow-principal User:StreamVaultPreprocessor --operation WRITE --topic streamvault.alerts
acl --allow-principal User:StreamVaultPreprocessor --operation READ  --group streamvault-pre-standard-b

# --- Source system account: WRITE on its own source topic only ---
acl --allow-principal "User:StreamVaultSource-PIPE_TAX_WITHHOLDING_001" --operation WRITE --topic streamvault.source.pipe_tax_withholding_001

# --- Topic Monitor account: READ on source/valid/reject + manifest ---
acl --allow-principal User:StreamVaultTopicMonitor --operation READ --topic streamvault.source.pipe_tax_withholding_001
acl --allow-principal User:StreamVaultTopicMonitor --operation READ --topic streamvault.valid.pipe_tax_withholding_001
acl --allow-principal User:StreamVaultTopicMonitor --operation READ --topic streamvault.reject.pipe_tax_withholding_001
acl --allow-principal User:StreamVaultTopicMonitor --operation READ --topic streamvault.batch.manifest
acl --allow-principal User:StreamVaultTopicMonitor --operation READ --group "streamvault-monitor-standard"

echo "ACLs applied for PIPE_TAX_WITHHOLDING_001"
