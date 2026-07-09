package com.bank.streamvault.monitor.consumer;

import com.bank.streamvault.monitor.model.TopicRole;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.NavigableSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for the core in-memory counting engine behind
 * HeaderCountingConsumer. No Kafka/Spring involved — record() is exercised
 * directly with synthetic (pipeline, batch, role, partition, offset) tuples,
 * exactly as the task brief calls for ("plain unit tests against injected
 * count maps").
 */
class CountAccumulatorTest {

    private static final String PIPELINE = "PIPE_CUSTODY_POS_001";
    private static final String BATCH = "BATCH_20260707_001";

    @Test
    void recordsAccumulateCountPerKey() {
        CountAccumulator accumulator = new CountAccumulator();

        accumulator.record(PIPELINE, BATCH, TopicRole.SOURCE, 0, 100L);
        accumulator.record(PIPELINE, BATCH, TopicRole.SOURCE, 0, 101L);
        accumulator.record(PIPELINE, BATCH, TopicRole.SOURCE, 1, 50L);
        accumulator.record(PIPELINE, BATCH, TopicRole.VALID, 0, 100L);

        List<ReconCountDelta> deltas = accumulator.drainDeltas();

        ReconCountDelta sourceDelta = deltas.stream()
                .filter(d -> d.topicRole() == TopicRole.SOURCE)
                .findFirst().orElseThrow();
        assertThat(sourceDelta.deltaCount()).isEqualTo(3);
        assertThat(sourceDelta.batchMinOffset()).isEqualTo(50L);
        assertThat(sourceDelta.batchMaxOffset()).isEqualTo(101L);

        ReconCountDelta validDelta = deltas.stream()
                .filter(d -> d.topicRole() == TopicRole.VALID)
                .findFirst().orElseThrow();
        assertThat(validDelta.deltaCount()).isEqualTo(1);
    }

    @Test
    void drainResetsDeltaButKeepsRetainedOffsets() {
        CountAccumulator accumulator = new CountAccumulator();

        accumulator.record(PIPELINE, BATCH, TopicRole.SOURCE, 0, 1L);
        List<ReconCountDelta> firstDrain = accumulator.drainDeltas();
        assertThat(firstDrain).hasSize(1);
        assertThat(firstDrain.get(0).deltaCount()).isEqualTo(1);

        // Nothing new recorded — second drain should yield no deltas at all
        // (drain() must not re-emit a zero-delta row).
        List<ReconCountDelta> secondDrain = accumulator.drainDeltas();
        assertThat(secondDrain).isEmpty();

        // But the retained per-partition offset set (used by Pass 2) must
        // still contain everything ever seen, drain or no drain.
        accumulator.record(PIPELINE, BATCH, TopicRole.SOURCE, 0, 2L);
        NavigableSet<Long> offsets = accumulator.offsetsFor(PIPELINE, BATCH, TopicRole.SOURCE).get(0);
        assertThat(offsets).containsExactly(1L, 2L);
    }

    @Test
    void separateBatchesAndPipelinesDoNotInterfere() {
        CountAccumulator accumulator = new CountAccumulator();

        accumulator.record(PIPELINE, "BATCH_A", TopicRole.SOURCE, 0, 1L);
        accumulator.record(PIPELINE, "BATCH_B", TopicRole.SOURCE, 0, 1L);
        accumulator.record("OTHER_PIPELINE", "BATCH_A", TopicRole.SOURCE, 0, 1L);

        List<ReconCountDelta> deltas = accumulator.drainDeltas();
        assertThat(deltas).hasSize(3);
        assertThat(deltas).allMatch(d -> d.deltaCount() == 1);
    }

    @Test
    void evictRemovesAllRolesForABatch() {
        CountAccumulator accumulator = new CountAccumulator();

        accumulator.record(PIPELINE, BATCH, TopicRole.SOURCE, 0, 1L);
        accumulator.record(PIPELINE, BATCH, TopicRole.VALID, 0, 1L);
        accumulator.record(PIPELINE, BATCH, TopicRole.REJECT, 0, 1L);
        assertThat(accumulator.trackedKeyCount()).isEqualTo(3);

        accumulator.evict(PIPELINE, BATCH);

        assertThat(accumulator.trackedKeyCount()).isZero();
        assertThat(accumulator.offsetsFor(PIPELINE, BATCH, TopicRole.SOURCE)).isEmpty();
    }

    @Test
    void unseenKeyYieldsEmptyOffsetMapNeverNull() {
        CountAccumulator accumulator = new CountAccumulator();
        assertThat(accumulator.offsetsFor("NOPE", "NOPE", TopicRole.SOURCE)).isEmpty();
    }
}
