package com.bank.streamvault.monitor.recon;

import com.bank.streamvault.monitor.model.BatchManifestRow;
import com.bank.streamvault.monitor.model.BatchStatus;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * README Section 11 deliverable: the JDBC half of the recon package —
 * ReconciliationService owns the counting/decision logic, this class owns
 * the actual UPDATE/INSERT statements against MONITOR.BATCH_MANIFEST and
 * MONITOR.DQ_ISSUE_REGISTER.
 */
@Slf4j
@Repository
public class BatchStatusUpdater {

    /** Default owner team for auto-raised recon issues; ops can reassign via OWNER_TEAM after triage. */
    private static final String DEFAULT_OWNER_TEAM = "DATA_ENGINEERING";
    private static final String MISSING_OFFSETS_CHECK_NAME = "RECON_OFFSET_COVERAGE";

    private static final String FETCH_PENDING_SQL = """
            SELECT PIPELINE_ID, SOURCE_BATCH_ID, EXPECTED_COUNT, STATUS, PUBLISHED_TS,
                   BATCH_OPEN_TS, BATCH_CLOSE_TS, SCHEMA_VERSION, SOURCE_SYSTEM
            FROM MONITOR.BATCH_MANIFEST
            WHERE STATUS IN ('PENDING', 'MISSING')
            """;

    private static final String UPDATE_STATUS_SQL = """
            UPDATE MONITOR.BATCH_MANIFEST SET STATUS = :status
            WHERE PIPELINE_ID = :pipelineId AND SOURCE_BATCH_ID = :sourceBatchId
            """;

    private static final String INSERT_DQ_ISSUE_SQL = """
            INSERT INTO MONITOR.DQ_ISSUE_REGISTER
              (ISSUE_ID, PIPELINE_ID, SOURCE_BATCH_ID, CHECK_NAME, SEVERITY, FAIL_DETAIL,
               OWNER_TEAM, SLA_RESOLVE_TS, RAISED_TS)
            VALUES
              (:issueId, :pipelineId, :sourceBatchId, :checkName, :severity, :failDetail,
               :ownerTeam, :slaResolveTs, :raisedTs)
            """;

    private final NamedParameterJdbcTemplate jdbc;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public BatchStatusUpdater(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public List<BatchManifestRow> fetchPendingAndMissing() {
        return jdbc.query(FETCH_PENDING_SQL, (rs, rowNum) -> new BatchManifestRow(
                rs.getString("PIPELINE_ID"),
                rs.getString("SOURCE_BATCH_ID"),
                rs.getLong("EXPECTED_COUNT"),
                BatchStatus.valueOf(rs.getString("STATUS")),
                toInstantOrNull(rs.getTimestamp("PUBLISHED_TS")),
                toInstantOrNull(rs.getTimestamp("BATCH_OPEN_TS")),
                toInstantOrNull(rs.getTimestamp("BATCH_CLOSE_TS")),
                rs.getString("SCHEMA_VERSION"),
                rs.getString("SOURCE_SYSTEM")));
    }

    public void markBalanced(String pipelineId, String sourceBatchId) {
        updateStatus(pipelineId, sourceBatchId, BatchStatus.BALANCED);
    }

    public void markMissing(String pipelineId, String sourceBatchId) {
        updateStatus(pipelineId, sourceBatchId, BatchStatus.MISSING);
    }

    public void markDuplicate(String pipelineId, String sourceBatchId) {
        updateStatus(pipelineId, sourceBatchId, BatchStatus.DUPLICATE);
    }

    private void updateStatus(String pipelineId, String sourceBatchId, BatchStatus status) {
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("pipelineId", pipelineId)
                .addValue("sourceBatchId", sourceBatchId)
                .addValue("status", status.name());
        try {
            jdbc.update(UPDATE_STATUS_SQL, params);
        } catch (Exception e) {
            log.error("BATCH_MANIFEST status update to {} failed for {}/{}: {}",
                    status, pipelineId, sourceBatchId, e.getMessage(), e);
        }
    }

    /**
     * Persists the Pass 2 offset-coverage result for a MISSING batch into
     * MONITOR.DQ_ISSUE_REGISTER (reusing the existing DQ issue table rather
     * than inventing a new one, since this module does not own the MONITOR
     * schema DDL). FAIL_DETAIL is a JSON document with the exact contract
     * scripts/replay_batch.sh needs:
     *
     * <pre>{@code
     * {
     *   "pipelineId": "PIPE_CUSTODY_POS_001",
     *   "sourceBatchId": "BATCH_20260707_001",
     *   "missingRanges": [
     *     { "partition": 3, "startOffset": 1200, "endOffset": 1204 },
     *     { "partition": 7, "startOffset": 88,   "endOffset": 88   }
     *   ]
     * }
     * }</pre>
     *
     * Each range is a closed interval [startOffset, endOffset] on that
     * partition of the pipeline's SOURCE topic, confirmed absent from both
     * the valid and reject topics for this batch (see
     * OffsetCoverageAnalyzer). replay_batch.sh can re-seek/re-produce exactly
     * these (partition, offset) pairs without needing to know anything else
     * about this module's internals.
     */
    public void recordMissingOffsetsIssue(String pipelineId, String sourceBatchId,
                                           List<MissingOffsetRange> missingRanges, String monitorGroup) {
        if (missingRanges.isEmpty()) {
            log.warn("Batch {}/{} marked MISSING but Pass 2 found zero missing offset ranges "
                            + "(likely lost in-memory offset-set state across a restart — see CountAccumulator "
                            + "limitation note); no DQ_ISSUE_REGISTER detail row written.",
                    pipelineId, sourceBatchId);
            return;
        }

        Map<String, Object> detail = new LinkedHashMap<>();
        detail.put("pipelineId", pipelineId);
        detail.put("sourceBatchId", sourceBatchId);
        detail.put("missingRanges", missingRanges.stream()
                .map(r -> Map.of("partition", r.partition(), "startOffset", r.startOffset(), "endOffset", r.endOffset()))
                .toList());

        String failDetail;
        try {
            failDetail = objectMapper.writeValueAsString(detail);
        } catch (Exception e) {
            log.error("Failed to serialize missing-offset detail for {}/{}: {}", pipelineId, sourceBatchId, e.getMessage(), e);
            return;
        }

        // "platinum" scope batches get a tighter SLA-to-resolve than
        // "standard" — this is a monitor-scope distinction (already known
        // from this instance's own config), not a business-payload lookup,
        // so it stays within the generic/business-area-agnostic contract.
        boolean isPlatinum = "platinum".equalsIgnoreCase(monitorGroup);
        String severity = isPlatinum ? "CRITICAL" : "HIGH";
        Instant now = Instant.now();
        Instant slaResolveTs = now.plus(isPlatinum ? 1 : 4, ChronoUnit.HOURS);

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("issueId", UUID.randomUUID().toString())
                .addValue("pipelineId", pipelineId)
                .addValue("sourceBatchId", sourceBatchId)
                .addValue("checkName", MISSING_OFFSETS_CHECK_NAME)
                .addValue("severity", severity)
                .addValue("failDetail", failDetail)
                .addValue("ownerTeam", DEFAULT_OWNER_TEAM)
                .addValue("slaResolveTs", Timestamp.from(slaResolveTs))
                .addValue("raisedTs", Timestamp.from(now));

        try {
            jdbc.update(INSERT_DQ_ISSUE_SQL, params);
        } catch (Exception e) {
            log.error("DQ_ISSUE_REGISTER insert failed for {}/{}: {}", pipelineId, sourceBatchId, e.getMessage(), e);
        }
    }

    private static Instant toInstantOrNull(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }
}
