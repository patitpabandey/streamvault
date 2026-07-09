package com.bank.streamvault.monitor.recon;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;

/**
 * Pass 2 offset-coverage check (README Section 11, last bullet): "every
 * source offset must appear in valid ∪ reject — pinpoints exactly which
 * offsets were dropped for targeted replay."
 *
 * Pure function over plain offset sets — deliberately has no Kafka/JDBC
 * dependency so it is directly unit-testable (task brief: "the
 * reconciliation engine's core correctness and deserve real test
 * coverage"). Inputs are typically sourced from
 * consumer.CountAccumulator#offsetsFor(...) for the three topic roles of one
 * (pipelineId, sourceBatchId).
 */
public final class OffsetCoverageAnalyzer {

    private OffsetCoverageAnalyzer() {
    }

    /**
     * @param sourceOffsetsByPartition offsets seen on the source topic, keyed by partition
     * @param validOffsetsByPartition  offsets seen on the valid topic, keyed by partition
     * @param rejectOffsetsByPartition offsets seen on the reject topic, keyed by partition
     * @return compacted contiguous ranges of source offsets not present in valid ∪ reject,
     *         empty if fully covered (i.e. nothing to replay).
     */
    public static List<MissingOffsetRange> computeMissingRanges(
            Map<Integer, ? extends NavigableSet<Long>> sourceOffsetsByPartition,
            Map<Integer, ? extends NavigableSet<Long>> validOffsetsByPartition,
            Map<Integer, ? extends NavigableSet<Long>> rejectOffsetsByPartition) {

        List<MissingOffsetRange> result = new ArrayList<>();

        for (Map.Entry<Integer, ? extends NavigableSet<Long>> entry : sourceOffsetsByPartition.entrySet()) {
            int partition = entry.getKey();
            NavigableSet<Long> sourceOffsets = entry.getValue();
            if (sourceOffsets == null || sourceOffsets.isEmpty()) {
                continue;
            }

            NavigableSet<Long> covered = new TreeSet<>();
            NavigableSet<Long> validForPartition = validOffsetsByPartition.get(partition);
            NavigableSet<Long> rejectForPartition = rejectOffsetsByPartition.get(partition);
            if (validForPartition != null) {
                covered.addAll(validForPartition);
            }
            if (rejectForPartition != null) {
                covered.addAll(rejectForPartition);
            }

            List<Long> missing = new ArrayList<>();
            for (Long offset : sourceOffsets) {
                if (!covered.contains(offset)) {
                    missing.add(offset);
                }
            }

            result.addAll(compactToRanges(partition, missing));
        }

        return result;
    }

    /** Collapse a sorted (ascending) list of missing offsets into contiguous inclusive ranges. */
    private static List<MissingOffsetRange> compactToRanges(int partition, List<Long> sortedMissingOffsets) {
        List<MissingOffsetRange> ranges = new ArrayList<>();
        if (sortedMissingOffsets.isEmpty()) {
            return ranges;
        }

        long rangeStart = sortedMissingOffsets.get(0);
        long rangeEnd = rangeStart;

        for (int i = 1; i < sortedMissingOffsets.size(); i++) {
            long offset = sortedMissingOffsets.get(i);
            if (offset == rangeEnd + 1) {
                rangeEnd = offset;
            } else {
                ranges.add(new MissingOffsetRange(partition, rangeStart, rangeEnd));
                rangeStart = offset;
                rangeEnd = offset;
            }
        }
        ranges.add(new MissingOffsetRange(partition, rangeStart, rangeEnd));
        return ranges;
    }
}
