package com.bank.streamvault.monitor.model;

import java.time.Instant;

/**
 * Row shape of MONITOR.BATCH_MANIFEST (README Section 11.1):
 *   BATCH_MANIFEST(PIPELINE_ID, SOURCE_BATCH_ID, EXPECTED_COUNT, STATUS
 *                  PENDING|BALANCED|PUBLISHED|MISSING|DUPLICATE, PUBLISHED_TS) PK(1,2)
 *
 * batchOpenTs/batchCloseTs/schemaVersion/sourceSystem are carried from the
 * Section 4.2 manifest JSON payload for observability; they are not part of
 * the PK/status columns called out in 11.1 but are useful diagnostic
 * context to persist alongside (columns are additive/nullable so this does
 * not change the PK contract).
 */
public record BatchManifestRow(
        String pipelineId,
        String sourceBatchId,
        long expectedCount,
        BatchStatus status,
        Instant publishedTs,
        Instant batchOpenTs,
        Instant batchCloseTs,
        String schemaVersion,
        String sourceSystem
) {
}
