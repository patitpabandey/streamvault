package com.bank.streamvault.preprocessor.model;

import lombok.Builder;
import lombok.Value;

/**
 * Immutable snapshot of one row of CONFIG.PIPELINE_CONFIG (Snowflake), read at
 * startup by {@link com.bank.streamvault.preprocessor.config.PipelineConfigLoader}
 * filtered to this instance's GROUP_NAME. One row drives one Kafka Streams
 * sub-topology (see topology.TopologyBuilder) — never a per-business-area POJO.
 *
 * business_key_column is carried through purely as metadata: the Preprocessor
 * itself never keys or dedups on it (dedup here is source_partition +
 * source_offset per Section 1 hard constraints / Section 9.3 idempotency
 * filter) — it is only consumed downstream by the Snowflake Gold MERGE.
 */
@Value
@Builder
public class PipelineConfig {

    String pipelineId;
    String pipelineName;
    String businessArea;
    String pipelineGroup;

    String sourceTopic;
    String validTopic;
    String rejectTopic;
    String dlqTopic;

    String sourceSchemaSubject;
    String validSchemaSubject;
    String rejectSchemaSubject;

    /** Gold MERGE key column name — informational only at this layer. */
    String businessKeyColumn;

    int sourcePartitionCount;

    String bronzeTable;
    String silverTable;
    String goldTable;
    String securedViewName;
    String listingName;
    String clientAccountLocator;

    String rejectS3Prefix;
    String clientTier;

    double volumeStddevThreshold;
    int volumeLookbackDays;

    int maxRetryAttempts;
    long retryBackoffMs;
    long producerTimeoutMs;

    String datazoneAssetId;
    String dataContractRef;
    int slaSeconds;

    boolean active;
}
