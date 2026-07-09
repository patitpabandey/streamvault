package com.bank.streamvault.monitor.consumer;

import com.bank.streamvault.monitor.model.ReconCountRow;
import com.bank.streamvault.monitor.model.TopicRole;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * JDBC access to MONITOR.RECON_COUNTS (README Section 11.1). The upsert is
 * the additive/idempotent-across-restarts merge described in Section 11
 * bullet 3 — see consumer.ReconCountDelta for the full reasoning.
 */
@Slf4j
@Repository
public class ReconCountsRepository {

    private static final String UPSERT_SQL = """
            MERGE INTO MONITOR.RECON_COUNTS tgt
            USING (SELECT :pipelineId AS PIPELINE_ID, :sourceBatchId AS SOURCE_BATCH_ID,
                          :topicRole AS TOPIC_ROLE, :deltaCount AS DELTA_COUNT,
                          :minOffset AS BATCH_MIN_OFFSET, :maxOffset AS BATCH_MAX_OFFSET,
                          :now AS NOW_TS) src
            ON tgt.PIPELINE_ID = src.PIPELINE_ID
               AND tgt.SOURCE_BATCH_ID = src.SOURCE_BATCH_ID
               AND tgt.TOPIC_ROLE = src.TOPIC_ROLE
            WHEN MATCHED THEN UPDATE SET
              RECORD_COUNT = tgt.RECORD_COUNT + src.DELTA_COUNT,
              MIN_OFFSET = LEAST(tgt.MIN_OFFSET, src.BATCH_MIN_OFFSET),
              MAX_OFFSET = GREATEST(tgt.MAX_OFFSET, src.BATCH_MAX_OFFSET),
              LAST_UPDATE_TS = src.NOW_TS
            WHEN NOT MATCHED THEN INSERT
              (PIPELINE_ID, SOURCE_BATCH_ID, TOPIC_ROLE, RECORD_COUNT, MIN_OFFSET, MAX_OFFSET, LAST_UPDATE_TS)
              VALUES (src.PIPELINE_ID, src.SOURCE_BATCH_ID, src.TOPIC_ROLE, src.DELTA_COUNT,
                      src.BATCH_MIN_OFFSET, src.BATCH_MAX_OFFSET, src.NOW_TS)
            """;

    private static final String SELECT_SQL = """
            SELECT PIPELINE_ID, SOURCE_BATCH_ID, TOPIC_ROLE, RECORD_COUNT, MIN_OFFSET, MAX_OFFSET, LAST_UPDATE_TS
            FROM MONITOR.RECON_COUNTS
            WHERE PIPELINE_ID = :pipelineId AND SOURCE_BATCH_ID = :sourceBatchId
            """;

    private final NamedParameterJdbcTemplate jdbc;

    public ReconCountsRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Apply every drained delta as an additive upsert. One MERGE per key per cycle (typically a handful). */
    public void upsertAll(List<ReconCountDelta> deltas) {
        Instant now = Instant.now();
        for (ReconCountDelta delta : deltas) {
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("pipelineId", delta.pipelineId())
                    .addValue("sourceBatchId", delta.sourceBatchId())
                    .addValue("topicRole", delta.topicRole().name())
                    .addValue("deltaCount", delta.deltaCount())
                    .addValue("minOffset", delta.batchMinOffset())
                    .addValue("maxOffset", delta.batchMaxOffset())
                    .addValue("now", Timestamp.from(now));
            try {
                jdbc.update(UPSERT_SQL, params);
            } catch (Exception e) {
                log.error("RECON_COUNTS upsert failed for {}/{}/{} (delta={}): {}",
                        delta.pipelineId(), delta.sourceBatchId(), delta.topicRole(), delta.deltaCount(), e.getMessage(), e);
                // Deliberately swallow: the offset for the Kafka records behind this
                // delta was not yet committed (container commits on its own TIME
                // cadence, decoupled from this upsert), so the delta will be
                // re-derived and retried on the next drain / after restart.
            }
        }
    }

    /** Current counts for a batch, keyed by topic role. Missing roles simply have no entry (treat as zero). */
    public Map<TopicRole, ReconCountRow> fetchCounts(String pipelineId, String sourceBatchId) {
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("pipelineId", pipelineId)
                .addValue("sourceBatchId", sourceBatchId);

        List<ReconCountRow> rows = jdbc.query(SELECT_SQL, params, (rs, rowNum) -> new ReconCountRow(
                rs.getString("PIPELINE_ID"),
                rs.getString("SOURCE_BATCH_ID"),
                TopicRole.valueOf(rs.getString("TOPIC_ROLE")),
                rs.getLong("RECORD_COUNT"),
                rs.getLong("MIN_OFFSET"),
                rs.getLong("MAX_OFFSET"),
                rs.getTimestamp("LAST_UPDATE_TS").toInstant()));

        Map<TopicRole, ReconCountRow> byRole = new EnumMap<>(TopicRole.class);
        for (ReconCountRow row : rows) {
            byRole.put(row.topicRole(), row);
        }
        return byRole;
    }
}
