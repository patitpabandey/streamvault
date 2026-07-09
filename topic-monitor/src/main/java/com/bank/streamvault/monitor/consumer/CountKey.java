package com.bank.streamvault.monitor.consumer;

import com.bank.streamvault.monitor.model.TopicRole;

/**
 * Aggregation key matching MONITOR.RECON_COUNTS' primary key
 * (PIPELINE_ID, SOURCE_BATCH_ID, TOPIC_ROLE).
 */
public record CountKey(String pipelineId, String sourceBatchId, TopicRole topicRole) {
}
