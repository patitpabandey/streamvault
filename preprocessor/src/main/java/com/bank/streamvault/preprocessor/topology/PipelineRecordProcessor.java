package com.bank.streamvault.preprocessor.topology;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.cache.PipelineSchemaCache;
import com.bank.streamvault.preprocessor.model.FieldSpec;
import com.bank.streamvault.preprocessor.model.PipelineConfig;
import com.bank.streamvault.preprocessor.model.RejectReason;
import com.bank.streamvault.preprocessor.processor.MessageProcessor;
import com.bank.streamvault.preprocessor.processor.PIIFilter;
import com.bank.streamvault.preprocessor.processor.SchemaEvolutionHandler;
import com.bank.streamvault.preprocessor.validation.FieldValidator;
import com.bank.streamvault.preprocessor.validation.ValidationFailure;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;

import java.util.List;
import java.util.Optional;

/**
 *
 * Implements Section 7.1 steps [2]-[4] for exactly one pipeline:
 *   [2] SchemaEvolutionHandler   — unknown fields nulled + alert
 *   [3] validation branches, first-match-wins (order supplied by TopologyBuilder:
 *       NullabilityValidator, MetadataValidator, BranchValidator, CountryValidator)
 *   [4] valid path: PIIFilter strip + alert, then envelope build
 *       reject path: envelope build + reject_code/reject_reason
 *
 * Uses the Processor API (not a DSL .mapValues()) specifically so
 * ProcessorContext#recordMetadata() is available — the Preprocessor's own
 * dedup/lineage key is source_partition + source_offset (Section 1 hard
 * constraints), which only the raw consumer record metadata can supply, not
 * anything carried in the record value.
 */
public class PipelineRecordProcessor implements Processor<String, GenericRecord, String, RoutedRecord> {

    private final PipelineConfig pipelineConfig;
    private final PipelineSchemaCache pipelineSchemaCache;
    private final SchemaEvolutionHandler schemaEvolutionHandler;
    private final List<FieldValidator> validatorsInOrder;
    private final PIIFilter piiFilter;
    private final MessageProcessor messageProcessor;
    private final AlertService alertService;

    private ProcessorContext<String, RoutedRecord> context;

    public PipelineRecordProcessor(PipelineConfig pipelineConfig,
                                    PipelineSchemaCache pipelineSchemaCache,
                                    SchemaEvolutionHandler schemaEvolutionHandler,
                                    List<FieldValidator> validatorsInOrder,
                                    PIIFilter piiFilter,
                                    MessageProcessor messageProcessor,
                                    AlertService alertService) {
        this.pipelineConfig = pipelineConfig;
        this.pipelineSchemaCache = pipelineSchemaCache;
        this.schemaEvolutionHandler = schemaEvolutionHandler;
        this.validatorsInOrder = validatorsInOrder;
        this.piiFilter = piiFilter;
        this.messageProcessor = messageProcessor;
        this.alertService = alertService;
    }

    @Override
    public void init(ProcessorContext<String, RoutedRecord> context) {
        this.context = context;
    }

    @Override
    public void process(Record<String, GenericRecord> record) {
        GenericRecord value = record.value();
        String pipelineId = pipelineConfig.getPipelineId();
        List<FieldSpec> fieldSpecs = pipelineSchemaCache.getFieldSpecs(pipelineId);

        List<String> unknownFields = schemaEvolutionHandler.handle(value, fieldSpecs);
        if (!unknownFields.isEmpty()) {
            alertService.raise(pipelineId, RejectReason.SCHEMA_EVOLUTION_UNKNOWN,
                    "Unknown source fields nulled: " + unknownFields);
        }

        Optional<ValidationFailure> failure = Optional.empty();
        for (FieldValidator validator : validatorsInOrder) {
            failure = validator.validate(value, fieldSpecs);
            if (failure.isPresent()) {
                break;
            }
        }

        int partition = context.recordMetadata().map(m -> m.partition()).orElse(-1);
        long offset = context.recordMetadata().map(m -> m.offset()).orElse(-1L);
        String batchId = extractBatchId(value);
        long processingTs = System.currentTimeMillis();

        RoutedRecord routed;
        if (failure.isPresent()) {
            GenericRecord reject = messageProcessor.buildRejectRecord(value, pipelineConfig, fieldSpecs,
                    batchId, partition, offset, processingTs, failure.get().code(), failure.get().reason());
            routed = new RoutedRecord(RoutedRecord.Destination.REJECT, reject);
        } else {
            List<String> piiStripped = piiFilter.strip(value, fieldSpecs);
            if (!piiStripped.isEmpty()) {
                alertService.raise(pipelineId, RejectReason.PII_FIELD_PRESENT, "PII fields stripped: " + piiStripped);
            }
            GenericRecord valid = messageProcessor.buildValidRecord(value, pipelineConfig, fieldSpecs,
                    batchId, partition, offset, processingTs);
            routed = new RoutedRecord(RoutedRecord.Destination.VALID, valid);
        }

        context.forward(record.withValue(routed));
    }

    private String extractBatchId(GenericRecord value) {
        if (value.getSchema().getField("source_batch_id") != null) {
            Object batchId = value.get("source_batch_id");
            if (batchId != null) {
                return batchId.toString();
            }
        }
        return "UNKNOWN";
    }
}
