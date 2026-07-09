package com.bank.streamvault.monitor.model;

/**
 * MONITOR.BATCH_MANIFEST.STATUS values, exactly as enumerated in README
 * Section 11.1.
 */
public enum BatchStatus {
    PENDING,
    BALANCED,
    PUBLISHED,
    MISSING,
    DUPLICATE
}
