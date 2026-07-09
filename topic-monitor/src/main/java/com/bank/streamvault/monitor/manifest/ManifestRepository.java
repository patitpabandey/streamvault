package com.bank.streamvault.monitor.manifest;

import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.format.DateTimeParseException;

/**
 * Inserts MONITOR.BATCH_MANIFEST rows from control-topic manifest messages
 * (README Section 11 bullet 4). Uses MERGE so redelivery of the same
 * manifest message (at-least-once consumption, or the same message being
 * independently observed by both the platinum and standard monitor scopes —
 * see PipelineConfigLoader#isInScope filtering) never clobbers a status
 * transition that ReconciliationService/BatchStatusUpdater may have already
 * applied: EXPECTED_COUNT/timestamps are only set on first insert.
 */
@Slf4j
@Repository
public class ManifestRepository {

    private static final String UPSERT_SQL = """
            MERGE INTO MONITOR.BATCH_MANIFEST tgt
            USING (SELECT :pipelineId AS PIPELINE_ID, :sourceBatchId AS SOURCE_BATCH_ID,
                          :expectedCount AS EXPECTED_COUNT, :batchOpenTs AS BATCH_OPEN_TS,
                          :batchCloseTs AS BATCH_CLOSE_TS, :schemaVersion AS SCHEMA_VERSION,
                          :sourceSystem AS SOURCE_SYSTEM) src
            ON tgt.PIPELINE_ID = src.PIPELINE_ID AND tgt.SOURCE_BATCH_ID = src.SOURCE_BATCH_ID
            WHEN NOT MATCHED THEN INSERT
              (PIPELINE_ID, SOURCE_BATCH_ID, EXPECTED_COUNT, STATUS,
               BATCH_OPEN_TS, BATCH_CLOSE_TS, SCHEMA_VERSION, SOURCE_SYSTEM)
              VALUES (src.PIPELINE_ID, src.SOURCE_BATCH_ID, src.EXPECTED_COUNT, 'PENDING',
                      src.BATCH_OPEN_TS, src.BATCH_CLOSE_TS, src.SCHEMA_VERSION, src.SOURCE_SYSTEM)
            """;

    private final NamedParameterJdbcTemplate jdbc;

    public ManifestRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insertPending(ManifestMessage message) {
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("pipelineId", message.pipelineId())
                .addValue("sourceBatchId", message.sourceBatchId())
                .addValue("expectedCount", message.expectedCount())
                .addValue("batchOpenTs", parseInstantOrNull(message.batchOpenTs()))
                .addValue("batchCloseTs", parseInstantOrNull(message.batchCloseTs()))
                .addValue("schemaVersion", message.schemaVersion())
                .addValue("sourceSystem", message.sourceSystem());
        try {
            jdbc.update(UPSERT_SQL, params);
        } catch (Exception e) {
            log.error("BATCH_MANIFEST insert failed for {}/{}: {}",
                    message.pipelineId(), message.sourceBatchId(), e.getMessage(), e);
        }
    }

    private static Timestamp parseInstantOrNull(String iso) {
        if (iso == null || iso.isBlank()) {
            return null;
        }
        try {
            return Timestamp.from(Instant.parse(iso));
        } catch (DateTimeParseException e) {
            log.warn("Unparsable manifest timestamp '{}' — storing NULL", iso);
            return null;
        }
    }
}
