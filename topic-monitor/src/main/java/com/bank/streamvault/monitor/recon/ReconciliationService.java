package com.bank.streamvault.monitor.recon;

import com.bank.streamvault.monitor.config.MonitorProperties;
import com.bank.streamvault.monitor.consumer.CountAccumulator;
import com.bank.streamvault.monitor.consumer.ReconCountsRepository;
import com.bank.streamvault.monitor.model.BatchManifestRow;
import com.bank.streamvault.monitor.model.ReconCountRow;
import com.bank.streamvault.monitor.model.TopicRole;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * README Section 11 deliverable: "ReconciliationService: when source =
 * valid + reject = expected_count -> STATUS = BALANCED (unlocks the DQ
 * gate)" plus the Pass 2 offset-coverage check on any batch that ends up
 * MISSING.
 *
 * The counting/decision logic ({@link #decide}) is a pure static method so
 * it is unit-testable without a database or Kafka — see the task brief's
 * call for real test coverage on "ReconciliationService's BALANCED-detection
 * logic". The JDBC side effects (reading current counts, writing status
 * transitions and DQ issues) are delegated to
 * {@link com.bank.streamvault.monitor.consumer.ReconCountsRepository} and
 * {@link BatchStatusUpdater} respectively.
 */
@Slf4j
@Service
public class ReconciliationService {

    private final BatchStatusUpdater batchStatusUpdater;
    private final ReconCountsRepository reconCountsRepository;
    private final CountAccumulator countAccumulator;
    private final MonitorProperties properties;

    /**
     * Fallback "first observed" timestamp per batch, used as the MISSING
     * timeout reference when the manifest's BATCH_CLOSE_TS is absent/unparsable.
     * BATCH_MANIFEST (Section 11.1) has no guaranteed CREATED_TS column, so
     * this in-memory map is the next best thing; it resets on app restart,
     * which just means the timeout clock restarts too (acceptable — a
     * restart mid-reconciliation is already a rare, already-late scenario).
     */
    private final Map<String, Instant> firstObservedPending = new ConcurrentHashMap<>();

    public ReconciliationService(BatchStatusUpdater batchStatusUpdater,
                                  ReconCountsRepository reconCountsRepository,
                                  CountAccumulator countAccumulator,
                                  MonitorProperties properties) {
        this.batchStatusUpdater = batchStatusUpdater;
        this.reconCountsRepository = reconCountsRepository;
        this.countAccumulator = countAccumulator;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${streamvault.monitor.recon-interval-ms:15000}")
    public void reconcile() {
        List<BatchManifestRow> candidates = batchStatusUpdater.fetchPendingAndMissing();
        for (BatchManifestRow batch : candidates) {
            evaluate(batch);
        }
    }

    void evaluate(BatchManifestRow batch) {
        String batchKey = batch.pipelineId() + "/" + batch.sourceBatchId();
        Instant reference = batch.batchCloseTs() != null
                ? batch.batchCloseTs()
                : firstObservedPending.computeIfAbsent(batchKey, k -> Instant.now());

        boolean timedOut = Duration.between(reference, Instant.now()).getSeconds() >= properties.getMissingTimeoutSeconds();

        Map<TopicRole, ReconCountRow> counts = reconCountsRepository.fetchCounts(batch.pipelineId(), batch.sourceBatchId());
        long sourceCount = countOf(counts, TopicRole.SOURCE);
        long validCount = countOf(counts, TopicRole.VALID);
        long rejectCount = countOf(counts, TopicRole.REJECT);

        BatchDecision decision = decide(sourceCount, validCount, rejectCount, batch.expectedCount(), timedOut);

        switch (decision) {
            case BALANCED -> {
                batchStatusUpdater.markBalanced(batch.pipelineId(), batch.sourceBatchId());
                countAccumulator.evict(batch.pipelineId(), batch.sourceBatchId());
                firstObservedPending.remove(batchKey);
                log.info("Batch BALANCED: {}/{} (source={} valid={} reject={} expected={})",
                        batch.pipelineId(), batch.sourceBatchId(), sourceCount, validCount, rejectCount, batch.expectedCount());
            }
            case DUPLICATE -> {
                batchStatusUpdater.markDuplicate(batch.pipelineId(), batch.sourceBatchId());
                log.warn("Batch DUPLICATE: {}/{} (source={} valid={} reject={} expected={})",
                        batch.pipelineId(), batch.sourceBatchId(), sourceCount, validCount, rejectCount, batch.expectedCount());
            }
            case MISSING -> {
                List<MissingOffsetRange> missingRanges = OffsetCoverageAnalyzer.computeMissingRanges(
                        countAccumulator.offsetsFor(batch.pipelineId(), batch.sourceBatchId(), TopicRole.SOURCE),
                        countAccumulator.offsetsFor(batch.pipelineId(), batch.sourceBatchId(), TopicRole.VALID),
                        countAccumulator.offsetsFor(batch.pipelineId(), batch.sourceBatchId(), TopicRole.REJECT));

                batchStatusUpdater.markMissing(batch.pipelineId(), batch.sourceBatchId());
                batchStatusUpdater.recordMissingOffsetsIssue(batch.pipelineId(), batch.sourceBatchId(),
                        missingRanges, properties.getGroup());

                log.error("Batch MISSING: {}/{} (source={} valid={} reject={} expected={}) — {} missing offset range(s) recorded",
                        batch.pipelineId(), batch.sourceBatchId(), sourceCount, validCount, rejectCount,
                        batch.expectedCount(), missingRanges.size());
                // Deliberately NOT evicting accumulator state here: if a
                // replay (scripts/replay_batch.sh) later fixes the gap, a
                // subsequent reconcile() pass can still see the fresh counts
                // and flip this to BALANCED.
            }
            case PENDING -> {
                // Not yet conclusive — nothing to do, re-evaluated next cycle.
            }
        }
    }

    /**
     * Pure decision function — no I/O, directly unit-testable.
     *
     * @param sourceCount   RECON_COUNTS.RECORD_COUNT for TOPIC_ROLE=SOURCE (0 if no row yet)
     * @param validCount    RECON_COUNTS.RECORD_COUNT for TOPIC_ROLE=VALID
     * @param rejectCount   RECON_COUNTS.RECORD_COUNT for TOPIC_ROLE=REJECT
     * @param expectedCount BATCH_MANIFEST.EXPECTED_COUNT
     * @param timedOut      whether this batch has been pending longer than the configured MISSING timeout
     */
    public static BatchDecision decide(long sourceCount, long validCount, long rejectCount, long expectedCount, boolean timedOut) {
        long validPlusReject = validCount + rejectCount;

        if (sourceCount == expectedCount && validPlusReject == expectedCount) {
            return BatchDecision.BALANCED;
        }
        if (sourceCount > expectedCount || validPlusReject > expectedCount) {
            return BatchDecision.DUPLICATE;
        }
        if (timedOut) {
            return BatchDecision.MISSING;
        }
        return BatchDecision.PENDING;
    }

    private static long countOf(Map<TopicRole, ReconCountRow> counts, TopicRole role) {
        ReconCountRow row = counts.get(role);
        return row == null ? 0L : row.recordCount();
    }
}
