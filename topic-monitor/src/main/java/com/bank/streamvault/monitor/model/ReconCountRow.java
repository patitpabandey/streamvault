package com.bank.streamvault.monitor.model;

import java.time.Instant;

/**
 * Row shape of MONITOR.RECON_COUNTS (README Section 11.1):
 *   RECON_COUNTS(PIPELINE_ID, SOURCE_BATCH_ID, TOPIC_ROLE, RECORD_COUNT,
 *                MIN_OFFSET, MAX_OFFSET, LAST_UPDATE_TS)  PK(1,2,3)
 *
 * MIN_OFFSET/MAX_OFFSET are the overall (cross-partition) bounds observed for
 * this (pipeline, batch, topic_role) — a coarse sanity range only. They are
 * NOT sufficient to detect gaps; that is what the Pass 2 offset-coverage
 * check (recon.OffsetCoverageAnalyzer) is for, using per-partition offset
 * sets retained separately in consumer.CountAccumulator.
 */
public record ReconCountRow(
        String pipelineId,
        String sourceBatchId,
        TopicRole topicRole,
        long recordCount,
        long minOffset,
        long maxOffset,
        Instant lastUpdateTs
) {
}
