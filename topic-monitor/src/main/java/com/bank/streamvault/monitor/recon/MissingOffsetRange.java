package com.bank.streamvault.monitor.recon;

/**
 * One contiguous run of source (partition, offset) pairs that never showed
 * up in valid ∪ reject for a batch marked MISSING — the Pass 2
 * offset-coverage output described in README Section 11's last bullet.
 *
 * CONTRACT for scripts/replay_batch.sh (not built in this module): given
 * pipelineId + sourceBatchId, replay every offset in
 * [startOffset, endOffset] (inclusive) on partition {@code partition} of the
 * pipeline's source topic. Ranges are per-partition and non-overlapping.
 * This is precise and complete: every offset in every reported range is
 * confirmed absent from both the valid and reject topics for this batch, so
 * targeted replay of exactly these ranges (rather than the whole batch) is
 * safe and sufficient to make the batch whole.
 *
 * See OffsetCoverageAnalyzer for how this is computed and
 * BatchStatusUpdater#recordMissingOffsetsIssue for how it is persisted
 * (as JSON in MONITOR.DQ_ISSUE_REGISTER.FAIL_DETAIL) for replay_batch.sh
 * to eventually consume.
 */
public record MissingOffsetRange(int partition, long startOffset, long endOffset) {

    public long count() {
        return endOffset - startOffset + 1;
    }
}
