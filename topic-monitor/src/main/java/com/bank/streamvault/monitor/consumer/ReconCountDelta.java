package com.bank.streamvault.monitor.consumer;

import com.bank.streamvault.monitor.model.TopicRole;

/**
 * One snapshot's worth of accumulated change for a single
 * (pipeline_id, source_batch_id, topic_role) key, produced by
 * {@link CountAccumulator#drainDeltas()} every upsert cycle.
 *
 * The upsert this feeds is additive/idempotent-across-restarts by design
 * (README Section 11 bullet 3):
 *   RECORD_COUNT = RECORD_COUNT + deltaCount   (MERGE ... UPDATE)
 *   MIN_OFFSET   = LEAST(MIN_OFFSET, batchMinOffset)
 *   MAX_OFFSET   = GREATEST(MAX_OFFSET, batchMaxOffset)
 * so a delta that is re-derived after a crash (because the Kafka offset for
 * the records behind it was never committed) is safe to add again — at
 * worst it is double counted once at the exact restart boundary, which is
 * the accepted at-least-once tradeoff called out in Section 11
 * ("Topic Monitor doesn't need exactly-once state").
 */
public record ReconCountDelta(
        String pipelineId,
        String sourceBatchId,
        TopicRole topicRole,
        long deltaCount,
        long batchMinOffset,
        long batchMaxOffset
) {
}
