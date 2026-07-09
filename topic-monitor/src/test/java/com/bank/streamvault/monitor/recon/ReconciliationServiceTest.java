package com.bank.streamvault.monitor.recon;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for ReconciliationService's BALANCED-detection logic
 * (README Section 11: "when source = valid + reject = expected_count ->
 * STATUS = BALANCED"). {@link ReconciliationService#decide} is a pure
 * static method, so these tests need no database, Kafka, or mocks.
 */
class ReconciliationServiceTest {

    @Test
    void balancedWhenSourceAndValidPlusRejectBothMatchExpected() {
        BatchDecision decision = ReconciliationService.decide(100, 90, 10, 100, false);
        assertThat(decision).isEqualTo(BatchDecision.BALANCED);
    }

    @Test
    void pendingWhenCountsAreShortAndNotYetTimedOut() {
        BatchDecision decision = ReconciliationService.decide(60, 40, 10, 100, false);
        assertThat(decision).isEqualTo(BatchDecision.PENDING);
    }

    @Test
    void missingWhenCountsAreShortAndTimedOut() {
        BatchDecision decision = ReconciliationService.decide(60, 40, 10, 100, true);
        assertThat(decision).isEqualTo(BatchDecision.MISSING);
    }

    @Test
    void missingTakesPriorityOverPendingOnlyAfterTimeout() {
        // Same counts, only the timedOut flag differs.
        assertThat(ReconciliationService.decide(0, 0, 0, 100, false)).isEqualTo(BatchDecision.PENDING);
        assertThat(ReconciliationService.decide(0, 0, 0, 100, true)).isEqualTo(BatchDecision.MISSING);
    }

    @Test
    void duplicateWhenValidPlusRejectExceedsExpected() {
        BatchDecision decision = ReconciliationService.decide(100, 95, 10, 100, false);
        assertThat(decision).isEqualTo(BatchDecision.DUPLICATE);
    }

    @Test
    void duplicateWhenSourceCountExceedsExpectedEvenIfDownstreamMatches() {
        BatchDecision decision = ReconciliationService.decide(105, 100, 5, 100, false);
        assertThat(decision).isEqualTo(BatchDecision.DUPLICATE);
    }

    @Test
    void duplicateTakesPriorityOverTimeout() {
        // An overshoot is conclusive regardless of the timeout flag.
        BatchDecision decision = ReconciliationService.decide(100, 95, 10, 100, true);
        assertThat(decision).isEqualTo(BatchDecision.DUPLICATE);
    }

    @Test
    void exactZeroExpectedCountBalancesImmediatelyWhenAllCountsAreZero() {
        // Edge case: an empty batch (expected_count = 0) should balance
        // trivially rather than wait for a timeout.
        BatchDecision decision = ReconciliationService.decide(0, 0, 0, 0, false);
        assertThat(decision).isEqualTo(BatchDecision.BALANCED);
    }
}
