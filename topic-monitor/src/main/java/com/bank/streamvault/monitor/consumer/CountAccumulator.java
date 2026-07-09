package com.bank.streamvault.monitor.consumer;

import com.bank.streamvault.monitor.model.TopicRole;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Pure in-memory counting engine behind HeaderCountingConsumer. Kept free of
 * any Kafka/Spring/JDBC types so it is trivially unit-testable (README task
 * brief: "these are the reconciliation engine's core correctness and
 * deserve real test coverage").
 *
 * Two things are tracked per (pipeline_id, source_batch_id, topic_role):
 *
 *  1. A delta counter + per-partition min/max offset "since the last drain"
 *     — this is all RECON_COUNTS needs (Section 11.1's schema has no
 *     partition column, so MIN/MAX_OFFSET are cross-partition sanity bounds
 *     only, not a gap-detection mechanism).
 *
 *  2. A per-partition NavigableSet of every offset seen so far (retained
 *     across drains, NOT reset) — cheap because these are header-derived
 *     longs, never payload. This is the raw material Pass 2
 *     (recon.OffsetCoverageAnalyzer) needs to compute exactly which source
 *     offsets never showed up in valid ∪ reject. It is evicted explicitly
 *     via {@link #evict(String, String)} once a batch reaches a terminal
 *     state (BALANCED, or MISSING-with-pass-2-already-run), so memory is
 *     bounded by in-flight batches rather than growing forever.
 *
 * LIMITATION (documented, not fixed here — see task TODO list): offset sets
 * are in-memory only. If this JVM restarts while a batch is still
 * unresolved, the retained offset-set history for that batch is lost and
 * Pass 2 would see only whatever offsets arrive after restart. This is
 * acceptable for now given batches normally resolve within the 120s SLA
 * (Section 13); a hardened version could instead re-scan the relevant
 * topic/partition/offset range on demand at MISSING-detection time.
 */
public class CountAccumulator {

    private final Map<CountKey, DeltaAggregate> deltas = new ConcurrentHashMap<>();
    private final Map<CountKey, Map<Integer, NavigableSet<Long>>> offsetSets = new ConcurrentHashMap<>();

    /** Record one header-counted message. Safe to call from multiple consumer threads. */
    public void record(String pipelineId, String sourceBatchId, TopicRole topicRole, int partition, long offset) {
        CountKey key = new CountKey(pipelineId, sourceBatchId, topicRole);

        deltas.computeIfAbsent(key, k -> new DeltaAggregate()).record(partition, offset);

        offsetSets.computeIfAbsent(key, k -> new ConcurrentHashMap<>())
                .computeIfAbsent(partition, p -> new ConcurrentSkipListSet<>())
                .add(offset);
    }

    /**
     * Snapshot and reset the "since last drain" deltas for every key that
     * has accumulated anything. Called on the {@code upsert-interval-ms}
     * schedule (default 5s per Section 11 bullet 3). Does NOT touch the
     * retained offset sets used by Pass 2.
     */
    public List<ReconCountDelta> drainDeltas() {
        List<ReconCountDelta> snapshot = new ArrayList<>();
        for (Map.Entry<CountKey, DeltaAggregate> entry : deltas.entrySet()) {
            DeltaAggregate agg = entry.getValue();
            ReconCountDelta drained = agg.drain(entry.getKey());
            if (drained != null) {
                snapshot.add(drained);
            }
        }
        return snapshot;
    }

    /**
     * Read-only view of the full per-partition offset set retained for a
     * given (pipeline, batch, role) — used by OffsetCoverageAnalyzer. Never
     * returns null; an unseen key yields an empty map.
     */
    public Map<Integer, NavigableSet<Long>> offsetsFor(String pipelineId, String sourceBatchId, TopicRole topicRole) {
        return offsetSets.getOrDefault(new CountKey(pipelineId, sourceBatchId, topicRole), Map.of());
    }

    /** Drop all retained state (deltas + offset sets) for a batch across all three topic roles. Call once terminal. */
    public void evict(String pipelineId, String sourceBatchId) {
        for (TopicRole role : TopicRole.values()) {
            CountKey key = new CountKey(pipelineId, sourceBatchId, role);
            deltas.remove(key);
            offsetSets.remove(key);
        }
    }

    /** Number of distinct (pipeline, batch, role) keys currently retained — exposed for metrics/tests. */
    public int trackedKeyCount() {
        return offsetSets.size();
    }

    private static final class DeltaAggregate {
        private final AtomicLong count = new AtomicLong();
        private final Map<Integer, long[]> perPartitionMinMax = new ConcurrentHashMap<>();

        synchronized void record(int partition, long offset) {
            count.incrementAndGet();
            perPartitionMinMax.compute(partition, (p, minMax) -> {
                if (minMax == null) {
                    return new long[] {offset, offset};
                }
                minMax[0] = Math.min(minMax[0], offset);
                minMax[1] = Math.max(minMax[1], offset);
                return minMax;
            });
        }

        synchronized ReconCountDelta drain(CountKey key) {
            long drainedCount = count.getAndSet(0);
            if (drainedCount == 0 && perPartitionMinMax.isEmpty()) {
                return null;
            }
            long min = Long.MAX_VALUE;
            long max = Long.MIN_VALUE;
            for (long[] minMax : perPartitionMinMax.values()) {
                min = Math.min(min, minMax[0]);
                max = Math.max(max, minMax[1]);
            }
            perPartitionMinMax.clear();
            if (drainedCount == 0) {
                return null;
            }
            return new ReconCountDelta(key.pipelineId(), key.sourceBatchId(), key.topicRole(), drainedCount, min, max);
        }
    }
}
