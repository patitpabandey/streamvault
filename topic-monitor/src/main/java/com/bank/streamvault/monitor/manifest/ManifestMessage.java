package com.bank.streamvault.monitor.manifest;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * JSON payload of streamvault.batch.manifest control-topic messages, exactly
 * as defined in README Section 4.2. Published by the manifest-watcher Lambda
 * on the S3 manifest.json PUT event — the batch-complete commit signal.
 *
 * {@code @JsonIgnoreProperties(ignoreUnknown = true)} so a future additive
 * field on the manifest contract does not break this consumer (mirrors the
 * SchemaEvolutionHandler tolerance the Preprocessor applies to source
 * records — this component just needs the fields it uses).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ManifestMessage(
        @JsonProperty("pipeline_id") String pipelineId,
        @JsonProperty("source_batch_id") String sourceBatchId,
        @JsonProperty("expected_count") long expectedCount,
        @JsonProperty("batch_open_ts") String batchOpenTs,
        @JsonProperty("batch_close_ts") String batchCloseTs,
        @JsonProperty("schema_version") String schemaVersion,
        @JsonProperty("source_system") String sourceSystem
) {
}
