package com.bank.streamvault.preprocessor.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 *
 * Binds the "streamvault.*" tree of application.yml. One Preprocessor instance
 * serves exactly one pipeline_group (GROUP_NAME env var) per Section 7.3.
 */
@Data
@ConfigurationProperties(prefix = "streamvault")
public class StreamVaultProperties {

    /** Which CONFIG.PIPELINE_CONFIG.PIPELINE_GROUP this instance serves — from GROUP_NAME env var. */
    private String groupName;

    private Kafka kafka = new Kafka();
    private Streams streams = new Streams();
    private Cache cache = new Cache();
    private Alert alert = new Alert();
    private Authorization authorization = new Authorization();

    @Data
    public static class Kafka {
        private String bootstrapServers;
        private String schemaRegistryUrl;
        /** Shared, hard-coded per Section 5.1 — not per-pipeline. */
        private String manifestTopic = "streamvault.batch.manifest";
        private String alertsTopic = "streamvault.alerts";
    }

    @Data
    public static class Streams {
        private String applicationIdPrefix = "streamvault-pre";
        private int numStreamThreads = 8;
        private long sessionTimeoutMs = 15000;
        private long heartbeatIntervalMs = 3000;
        private long producerMaxBlockMsDefault = 30000;
        private String stateDir = "/tmp/kafka-streams";
    }

    @Data
    public static class Cache {
        /** How often PipelineConfigLoader re-reads CONFIG.* and refreshes PipelineSchemaCache. */
        private long refreshSeconds = 300;
    }

    @Data
    public static class Alert {
        private String snsTopicArn;
        /** AWS Secrets Manager secret id/path holding the SNS topic ARN, if treated as environment-specific secret material. */
        private String snsTopicArnSecretId;
    }

    @Data
    public static class Authorization {
        /** If true, a pipeline whose source-topic READ ACL check fails is skipped + alerted rather than failing app startup. */
        private boolean skipUnauthorizedPipelines = true;
    }
}
