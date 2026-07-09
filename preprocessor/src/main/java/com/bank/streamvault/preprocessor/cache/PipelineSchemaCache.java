package com.bank.streamvault.preprocessor.cache;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.model.FieldSpec;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 *
 * In-memory cache of CONFIG.PIPELINE_SCHEMA_CONFIG, keyed by pipeline_id ->
 * its ordered (field_order) list of {@link FieldSpec}. This is the ONLY place
 * in the Preprocessor that knows what fields a given pipeline's records
 * contain — validation, PII stripping, and schema-evolution handling all
 * iterate this list rather than referencing any business field name directly.
 *
 * Per Section 7.4 "Reference DB down": a failed refresh MUST retain the stale
 * snapshot and alert, never block or clear the cache. Per "No schema specs
 * for pipeline": a pipeline with an empty field-spec list is a distinct,
 * fatal-for-that-pipeline-only condition — callers (TopologyBuilder) must
 * check {@link #hasSpecs(String)} before wiring that pipeline's sub-topology.
 */
@Slf4j
@Component
public class PipelineSchemaCache {

    private final AlertService alertService;

    /** volatile reference swap = readers never see a partially-updated map. */
    private volatile Map<String, List<FieldSpec>> specsByPipeline = Map.of();

    private volatile boolean everSucceeded = false;

    public PipelineSchemaCache(AlertService alertService) {
        this.alertService = alertService;
    }

    /**
     * Atomically replaces the whole snapshot. Called by PipelineConfigLoader
     * after a successful JDBC read. An empty map from a failed read must
     * NEVER be passed here — callers should catch their own JDBC exceptions
     * and call {@link #markRefreshFailed(String)} instead so the previous
     * snapshot survives.
     */
    public void replaceAll(Map<String, List<FieldSpec>> freshSnapshot) {
        Map<String, List<FieldSpec>> ordered = new ConcurrentHashMap<>();
        freshSnapshot.forEach((pipelineId, specs) -> ordered.put(pipelineId, FieldSpec.sorted(specs)));
        this.specsByPipeline = Map.copyOf(ordered);
        this.everSucceeded = true;
        log.info("PipelineSchemaCache refreshed: {} pipelines, {} total field specs",
                ordered.size(), ordered.values().stream().mapToInt(List::size).sum());
    }

    /** Reference DB down (or any refresh failure): retain stale cache, alert, never block processing. */
    public void markRefreshFailed(String reason) {
        if (everSucceeded) {
            log.warn("PipelineSchemaCache refresh failed — retaining stale snapshot ({} pipelines). Reason: {}",
                    specsByPipeline.size(), reason);
            alertService.raise("PipelineSchemaCache", "Reference DB refresh failed, retaining stale cache: " + reason);
        } else {
            log.error("PipelineSchemaCache has NEVER successfully loaded. Reason: {}", reason);
            alertService.raise("PipelineSchemaCache", "Initial load failed, cache is empty: " + reason);
        }
    }

    public List<FieldSpec> getFieldSpecs(String pipelineId) {
        return specsByPipeline.getOrDefault(pipelineId, List.of());
    }

    public boolean hasSpecs(String pipelineId) {
        List<FieldSpec> specs = specsByPipeline.get(pipelineId);
        return specs != null && !specs.isEmpty();
    }

    public java.util.Set<String> knownPipelineIds() {
        return specsByPipeline.keySet();
    }
}
