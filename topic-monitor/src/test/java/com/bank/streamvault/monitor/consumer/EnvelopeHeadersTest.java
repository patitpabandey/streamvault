package com.bank.streamvault.monitor.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class EnvelopeHeadersTest {

    private static ConsumerRecord<byte[], byte[]> recordWithHeaders(String pipelineId, String batchId,
                                                                     String partition, String offset) {
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("streamvault.valid.pipe_x", 0, 42L, null, null);
        if (pipelineId != null) {
            record.headers().add(new RecordHeader(EnvelopeHeaders.PIPELINE_ID, pipelineId.getBytes(StandardCharsets.UTF_8)));
        }
        if (batchId != null) {
            record.headers().add(new RecordHeader(EnvelopeHeaders.SOURCE_BATCH_ID, batchId.getBytes(StandardCharsets.UTF_8)));
        }
        if (partition != null) {
            record.headers().add(new RecordHeader(EnvelopeHeaders.SOURCE_PARTITION, partition.getBytes(StandardCharsets.UTF_8)));
        }
        if (offset != null) {
            record.headers().add(new RecordHeader(EnvelopeHeaders.SOURCE_OFFSET, offset.getBytes(StandardCharsets.UTF_8)));
        }
        return record;
    }

    @Test
    void parsesAllFourEnvelopeHeaders() {
        var record = recordWithHeaders("PIPE_CUSTODY_POS_001", "BATCH_20260707_001", "3", "1200");

        EnvelopeHeaders.Parsed parsed = EnvelopeHeaders.parse(record);

        assertThat(parsed).isNotNull();
        assertThat(parsed.pipelineId()).isEqualTo("PIPE_CUSTODY_POS_001");
        assertThat(parsed.sourceBatchId()).isEqualTo("BATCH_20260707_001");
        assertThat(parsed.sourcePartition()).isEqualTo(3);
        assertThat(parsed.sourceOffset()).isEqualTo(1200L);
    }

    @Test
    void returnsNullWhenAnyHeaderIsMissing() {
        var record = recordWithHeaders("PIPE_CUSTODY_POS_001", null, "3", "1200");
        assertThat(EnvelopeHeaders.parse(record)).isNull();
    }

    @Test
    void returnsNullWhenNumericHeaderIsUnparsable() {
        var record = recordWithHeaders("PIPE_CUSTODY_POS_001", "BATCH_1", "not-a-number", "1200");
        assertThat(EnvelopeHeaders.parse(record)).isNull();
    }
}
