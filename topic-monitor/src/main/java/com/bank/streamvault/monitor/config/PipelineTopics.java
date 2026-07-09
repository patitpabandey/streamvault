package com.bank.streamvault.monitor.config;

/**
 * Minimal projection of CONFIG.PIPELINE_CONFIG needed by the Topic Monitor.
 * Deliberately excludes every business-area-specific column (business key,
 * bronze/silver/gold tables, listing config, etc.) — the monitor only ever
 * needs to know which topics exist and which scope (pipeline_group) they
 * belong to.
 */
public record PipelineTopics(
        String pipelineId,
        String pipelineGroup,
        String sourceTopic,
        String validTopic,
        String rejectTopic
) {
}
