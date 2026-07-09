package com.bank.streamvault.preprocessor.topology;

import org.apache.avro.generic.GenericRecord;

/**
 *
 * Output of {@link PipelineRecordProcessor}: the fully-built envelope
 * (valid or reject, per Section 6.2/6.3) plus which sink topic it belongs
 * on. TopologyBuilder splits a KStream<String, RoutedRecord> on
 * {@link Destination} into the pipeline's valid/reject topics.
 */
public record RoutedRecord(Destination destination, GenericRecord record) {

    public enum Destination {
        VALID, REJECT
    }
}
