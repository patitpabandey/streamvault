package com.bank.streamvault.monitor.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;

/**
 * Parses the envelope Kafka headers called out in README Section 6.3
 * ("Envelope fields (pipeline_id, source_partition, source_offset,
 * source_batch_id) are ALSO written as Kafka headers so the Topic Monitor
 * can count without deserializing") and Section 11.
 *
 * ASSUMED WIRE CONVENTION (the README does not pin this down): header
 * values are UTF-8 strings, including the numeric ones (source_partition,
 * source_offset), e.g. "12" rather than a 4/8-byte binary encoding. This is
 * the convention used by common Kafka Streams/Connect SMTs (e.g.
 * InsertHeader/HeaderFrom) and is the most interoperable choice across the
 * S3 Source Connector (writing headers on the source topic) and the
 * Preprocessor (writing them on valid/reject). If the eventual producer-side
 * implementation instead emits fixed-width binary offsets, only this class
 * needs to change — everything downstream consumes the parsed {@link Parsed} record.
 */
public final class EnvelopeHeaders {

    public static final String PIPELINE_ID = "pipeline_id";
    public static final String SOURCE_BATCH_ID = "source_batch_id";
    public static final String SOURCE_PARTITION = "source_partition";
    public static final String SOURCE_OFFSET = "source_offset";

    private EnvelopeHeaders() {
    }

    /**
     * Extract the four envelope headers from a record. Returns null (and
     * lets the caller count/log a parse failure) if any required header is
     * missing or unparsable — a record with incomplete envelope headers
     * cannot be attributed to a (pipeline, batch, topic_role) count and must
     * not silently corrupt reconciliation.
     */
    public static Parsed parse(ConsumerRecord<byte[], byte[]> record) {
        String pipelineId = headerValue(record, PIPELINE_ID);
        String sourceBatchId = headerValue(record, SOURCE_BATCH_ID);
        String sourcePartitionStr = headerValue(record, SOURCE_PARTITION);
        String sourceOffsetStr = headerValue(record, SOURCE_OFFSET);

        if (pipelineId == null || sourceBatchId == null || sourcePartitionStr == null || sourceOffsetStr == null) {
            return null;
        }
        try {
            int sourcePartition = Integer.parseInt(sourcePartitionStr.trim());
            long sourceOffset = Long.parseLong(sourceOffsetStr.trim());
            return new Parsed(pipelineId, sourceBatchId, sourcePartition, sourceOffset);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String headerValue(ConsumerRecord<byte[], byte[]> record, String key) {
        Header header = record.headers().lastHeader(key);
        if (header == null || header.value() == null) {
            return null;
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    public record Parsed(String pipelineId, String sourceBatchId, int sourcePartition, long sourceOffset) {
    }
}
