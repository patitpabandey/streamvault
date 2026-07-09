package com.bank.streamvault.monitor.model;

import java.time.Instant;

/**
 * Row shape of MONITOR.DQ_ISSUE_REGISTER (README Section 11.1):
 *   DQ_ISSUE_REGISTER(ISSUE_ID, PIPELINE_ID, SOURCE_BATCH_ID, CHECK_NAME,
 *                      SEVERITY, FAIL_DETAIL, OWNER_TEAM, DATAZONE_ISSUE_ID,
 *                      SLA_RESOLVE_TS, RESOLVED_TS, RESOLUTION_NOTE, RAISED_TS)
 *
 * The Topic Monitor is one of (potentially several) writers of this table.
 * It writes rows with CHECK_NAME = "RECON_OFFSET_COVERAGE" when a batch is
 * marked MISSING — see recon.OffsetCoverageAnalyzer and
 * recon.BatchStatusUpdater#recordMissingOffsetsIssue for the FAIL_DETAIL
 * JSON contract consumed by scripts/replay_batch.sh.
 */
public record DqIssueRegisterRow(
        String issueId,
        String pipelineId,
        String sourceBatchId,
        String checkName,
        String severity,
        String failDetail,
        String ownerTeam,
        String dataZoneIssueId,
        Instant slaResolveTs,
        Instant resolvedTs,
        String resolutionNote,
        Instant raisedTs
) {
}
