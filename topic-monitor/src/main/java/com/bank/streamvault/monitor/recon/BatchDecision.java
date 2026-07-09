package com.bank.streamvault.monitor.recon;

/**
 * Outcome of evaluating one batch's counts against its manifest
 * expected_count (README Section 11: "when source = valid + reject =
 * expected_count -> STATUS = BALANCED").
 */
public enum BatchDecision {
    /** Not yet conclusive — keep waiting, no status change. */
    PENDING,
    /** source = valid + reject = expected_count. Unlocks the DQ gate. */
    BALANCED,
    /** Overshoot: more records observed than the manifest expects (replay/reprocess artifact). */
    DUPLICATE,
    /** Timed out without balancing — triggers Pass 2 offset-coverage + a DQ_ISSUE_REGISTER alert. */
    MISSING
}
