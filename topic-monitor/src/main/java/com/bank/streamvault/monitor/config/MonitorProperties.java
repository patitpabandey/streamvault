package com.bank.streamvault.monitor.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Binds streamvault.monitor.* from application.yml (env-overridable).
 */
@ConfigurationProperties(prefix = "streamvault.monitor")
public class MonitorProperties {

    /**
     * Which monitor scope this instance runs as. Drives both the Kafka
     * consumer group.id (streamvault-monitor-<group>) and which
     * pipeline_group rows it subscribes to:
     *   "platinum" -> CONFIG.PIPELINE_CONFIG.PIPELINE_GROUP = 'platinum'
     *   "standard" -> CONFIG.PIPELINE_CONFIG.PIPELINE_GROUP IN ('standard-a','standard-b')
     * Only these two values are valid — see config.PipelineConfigLoader.
     */
    private String group = "platinum";

    /** How often accumulated in-memory deltas are upserted to MONITOR.RECON_COUNTS. */
    private long upsertIntervalMs = 5000L;

    /** How often ReconciliationService re-evaluates pending/missing batches. */
    private long reconIntervalMs = 15000L;

    /**
     * How long (from batch_close_ts, or manifest-insert time if close_ts is
     * absent) a batch is allowed to remain unbalanced before it is flipped to
     * MISSING and Pass 2 offset-coverage runs. Generous relative to the
     * 120s end-to-end SLA (Section 13) to avoid false positives from normal
     * pipeline lag.
     */
    private long missingTimeoutSeconds = 600L;

    /** Number of consumer threads in the header-counting listener container. */
    private int consumerConcurrency = 3;

    public String getGroup() {
        return group;
    }

    public void setGroup(String group) {
        this.group = group;
    }

    public long getUpsertIntervalMs() {
        return upsertIntervalMs;
    }

    public void setUpsertIntervalMs(long upsertIntervalMs) {
        this.upsertIntervalMs = upsertIntervalMs;
    }

    public long getReconIntervalMs() {
        return reconIntervalMs;
    }

    public void setReconIntervalMs(long reconIntervalMs) {
        this.reconIntervalMs = reconIntervalMs;
    }

    public long getMissingTimeoutSeconds() {
        return missingTimeoutSeconds;
    }

    public void setMissingTimeoutSeconds(long missingTimeoutSeconds) {
        this.missingTimeoutSeconds = missingTimeoutSeconds;
    }

    public int getConsumerConcurrency() {
        return consumerConcurrency;
    }

    public void setConsumerConcurrency(int consumerConcurrency) {
        this.consumerConcurrency = consumerConcurrency;
    }

    /** Kafka consumer group id for this instance, per README Section 11 bullet 1. */
    public String consumerGroupId() {
        return "streamvault-monitor-" + group;
    }
}
