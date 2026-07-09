package com.bank.streamvault.monitor.recon;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for the Pass 2 offset-coverage check (README Section 11, last
 * bullet). Pure-function logic over plain offset sets — no Kafka/JDBC.
 */
class OffsetCoverageAnalyzerTest {

    private static NavigableSet<Long> setOf(long... values) {
        NavigableSet<Long> set = new TreeSet<>();
        for (long v : values) {
            set.add(v);
        }
        return set;
    }

    @Test
    void fullyCoveredBatchHasNoMissingRanges() {
        Map<Integer, NavigableSet<Long>> source = Map.of(0, setOf(1, 2, 3, 4, 5));
        Map<Integer, NavigableSet<Long>> valid = Map.of(0, setOf(1, 2, 3));
        Map<Integer, NavigableSet<Long>> reject = Map.of(0, setOf(4, 5));

        List<MissingOffsetRange> result = OffsetCoverageAnalyzer.computeMissingRanges(source, valid, reject);

        assertThat(result).isEmpty();
    }

    @Test
    void singleContiguousGapIsCompactedToOneRange() {
        Map<Integer, NavigableSet<Long>> source = Map.of(0, setOf(1, 2, 3, 4, 5, 6));
        Map<Integer, NavigableSet<Long>> valid = Map.of(0, setOf(1, 2));
        Map<Integer, NavigableSet<Long>> reject = Map.of(0, setOf(6));
        // 3,4,5 missing from valid U reject

        List<MissingOffsetRange> result = OffsetCoverageAnalyzer.computeMissingRanges(source, valid, reject);

        assertThat(result).containsExactly(new MissingOffsetRange(0, 3L, 5L));
    }

    @Test
    void nonContiguousGapsProduceMultipleRanges() {
        Map<Integer, NavigableSet<Long>> source = Map.of(0, setOf(1, 2, 3, 4, 5, 6, 7, 8));
        Map<Integer, NavigableSet<Long>> valid = Map.of(0, setOf(1, 4, 5, 8));
        Map<Integer, NavigableSet<Long>> reject = Map.of();
        // missing: 2,3 and 6,7

        List<MissingOffsetRange> result = OffsetCoverageAnalyzer.computeMissingRanges(source, valid, reject);

        assertThat(result).containsExactlyInAnyOrder(
                new MissingOffsetRange(0, 2L, 3L),
                new MissingOffsetRange(0, 6L, 7L));
    }

    @Test
    void gapsAreComputedIndependentlyPerPartition() {
        Map<Integer, NavigableSet<Long>> source = Map.of(
                0, setOf(1, 2, 3),
                1, setOf(10, 11, 12));
        Map<Integer, NavigableSet<Long>> valid = Map.of(
                0, setOf(1, 3),   // partition 0 missing offset 2
                1, setOf(10, 11, 12)); // partition 1 fully covered
        Map<Integer, NavigableSet<Long>> reject = Map.of();

        List<MissingOffsetRange> result = OffsetCoverageAnalyzer.computeMissingRanges(source, valid, reject);

        assertThat(result).containsExactly(new MissingOffsetRange(0, 2L, 2L));
    }

    @Test
    void entirelyMissingPartitionReportsFullSourceRange() {
        Map<Integer, NavigableSet<Long>> source = Map.of(2, setOf(100, 101, 102));
        Map<Integer, NavigableSet<Long>> valid = Map.of();
        Map<Integer, NavigableSet<Long>> reject = Map.of();

        List<MissingOffsetRange> result = OffsetCoverageAnalyzer.computeMissingRanges(source, valid, reject);

        assertThat(result).containsExactly(new MissingOffsetRange(2, 100L, 102L));
    }
}
