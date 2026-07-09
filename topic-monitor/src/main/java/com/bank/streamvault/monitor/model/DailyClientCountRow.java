package com.bank.streamvault.monitor.model;

import java.time.LocalDate;

/**
 * Row shape of MONITOR.DAILY_CLIENT_COUNTS (README Section 11.1):
 *   DAILY_CLIENT_COUNTS(PIPELINE_ID, CLIENT_ID, RUN_DATE, RECORD_COUNT) PK(1,2,3)
 *
 * NOTE: per README Section 9.5, this table is populated by the Snowflake
 * Gold-merge stored procedure (SP_SILVER_TO_GOLD_<pipeline_id>), not by the
 * Topic Monitor — the Topic Monitor never inspects payloads and has no
 * CLIENT_ID to report. This model class is included per the deliverable
 * spec (Section 11.1 lists all four MONITOR tables) so any future
 * read-side tooling in this module (e.g. an ops query endpoint) has a typed
 * row shape available; it is not written by anything in this module today.
 */
public record DailyClientCountRow(
        String pipelineId,
        String clientId,
        LocalDate runDate,
        long recordCount
) {
}
