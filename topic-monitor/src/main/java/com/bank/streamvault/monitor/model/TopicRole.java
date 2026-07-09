package com.bank.streamvault.monitor.model;

/**
 * Which leg of a pipeline's Kafka fan-out a topic represents. Derived purely
 * from the fixed naming convention in README Section 5.1
 * (streamvault.source.<id> / streamvault.valid.<id> / streamvault.reject.<id>)
 * — never from record content, so this stays business-area-agnostic.
 */
public enum TopicRole {
    SOURCE,
    VALID,
    REJECT;

    private static final String SOURCE_PREFIX = "streamvault.source.";
    private static final String VALID_PREFIX = "streamvault.valid.";
    private static final String REJECT_PREFIX = "streamvault.reject.";

    /**
     * Classify a topic name into its role using the global naming convention.
     * Returns null for topics the Topic Monitor does not header-count
     * (e.g. streamvault.batch.manifest, streamvault.dlq.*, streamvault.alerts).
     */
    public static TopicRole fromTopicName(String topic) {
        if (topic == null) {
            return null;
        }
        if (topic.startsWith(SOURCE_PREFIX)) {
            return SOURCE;
        }
        if (topic.startsWith(VALID_PREFIX)) {
            return VALID;
        }
        if (topic.startsWith(REJECT_PREFIX)) {
            return REJECT;
        }
        return null;
    }
}
