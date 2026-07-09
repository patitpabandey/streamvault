package com.bank.streamvault.preprocessor.topology;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.authorization.TopicAuthorizationChecker;
import com.bank.streamvault.preprocessor.cache.PipelineSchemaCache;
import com.bank.streamvault.preprocessor.config.PipelineConfigLoader;
import com.bank.streamvault.preprocessor.model.PipelineConfig;
import com.bank.streamvault.preprocessor.processor.MessageProcessor;
import com.bank.streamvault.preprocessor.processor.PIIFilter;
import com.bank.streamvault.preprocessor.processor.SchemaEvolutionHandler;
import com.bank.streamvault.preprocessor.serialization.AvroSerdes;
import com.bank.streamvault.preprocessor.validation.BranchValidator;
import com.bank.streamvault.preprocessor.validation.CountryValidator;
import com.bank.streamvault.preprocessor.validation.FieldValidator;
import com.bank.streamvault.preprocessor.validation.MetadataValidator;
import com.bank.streamvault.preprocessor.validation.NullabilityValidator;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 *
 * Builds ONE Kafka Streams Topology containing one independent
 * sub-topology per active, schema-known, ACL-authorized pipeline in this
 * instance's GROUP_NAME — never a separate KafkaStreams application per
 * pipeline. Each sub-topology is source -> [SchemaEvolutionHandler ->
 * validate -> branch] -> valid/reject topic (Section 7.1).
 *
 * Two conditions exclude a pipeline from the shared Topology WITHOUT
 * affecting any other pipeline in the group (Section 7.4):
 *  - "No schema specs for pipeline": PipelineSchemaCache.hasSpecs() is false
 *  - "READ ACL check failed": TopicAuthorizationChecker.hasReadAccess() is false
 * Both are alerted by their respective components before this method skips
 * the pipeline.
 */
@Slf4j
@Component
public class TopologyBuilder {

    private final PipelineConfigLoader pipelineConfigLoader;
    private final PipelineSchemaCache pipelineSchemaCache;
    private final TopicAuthorizationChecker authorizationChecker;
    private final AvroSerdes avroSerdes;
    private final SchemaEvolutionHandler schemaEvolutionHandler;
    private final NullabilityValidator nullabilityValidator;
    private final MetadataValidator metadataValidator;
    private final BranchValidator branchValidator;
    private final CountryValidator countryValidator;
    private final PIIFilter piiFilter;
    private final MessageProcessor messageProcessor;
    private final AlertService alertService;

    public TopologyBuilder(PipelineConfigLoader pipelineConfigLoader,
                            PipelineSchemaCache pipelineSchemaCache,
                            TopicAuthorizationChecker authorizationChecker,
                            AvroSerdes avroSerdes,
                            SchemaEvolutionHandler schemaEvolutionHandler,
                            NullabilityValidator nullabilityValidator,
                            MetadataValidator metadataValidator,
                            BranchValidator branchValidator,
                            CountryValidator countryValidator,
                            PIIFilter piiFilter,
                            MessageProcessor messageProcessor,
                            AlertService alertService) {
        this.pipelineConfigLoader = pipelineConfigLoader;
        this.pipelineSchemaCache = pipelineSchemaCache;
        this.authorizationChecker = authorizationChecker;
        this.avroSerdes = avroSerdes;
        this.schemaEvolutionHandler = schemaEvolutionHandler;
        this.nullabilityValidator = nullabilityValidator;
        this.metadataValidator = metadataValidator;
        this.branchValidator = branchValidator;
        this.countryValidator = countryValidator;
        this.piiFilter = piiFilter;
        this.messageProcessor = messageProcessor;
        this.alertService = alertService;
    }

    public Topology build() {
        StreamsBuilder builder = new StreamsBuilder();
        // Section 7.1 step 3: first-match-wins order.
        List<FieldValidator> validatorsInOrder = List.of(nullabilityValidator, metadataValidator, branchValidator, countryValidator);

        int wired = 0;
        for (PipelineConfig pipelineConfig : pipelineConfigLoader.activePipelines()) {
            if (!pipelineSchemaCache.hasSpecs(pipelineConfig.getPipelineId())) {
                log.error("Skipping pipeline '{}': no CONFIG.PIPELINE_SCHEMA_CONFIG rows (CatalogSchemaNotFound)", pipelineConfig.getPipelineId());
                continue; // already alerted by PipelineConfigLoader
            }
            if (!authorizationChecker.hasReadAccess(pipelineConfig)) {
                continue; // already alerted by TopicAuthorizationChecker
            }
            addPipelineSubtopology(builder, pipelineConfig, validatorsInOrder);
            wired++;
        }

        log.info("TopologyBuilder wired {} of {} active pipelines for group '{}'",
                wired, pipelineConfigLoader.activePipelines().size(), pipelineConfigLoader.activePipelines().isEmpty() ? "?" : pipelineConfigLoader.activePipelines().get(0).getPipelineGroup());

        return builder.build();
    }

    private void addPipelineSubtopology(StreamsBuilder builder, PipelineConfig cfg, List<FieldValidator> validatorsInOrder) {
        Serde<String> keySerde = Serdes.String();
        Serde<GenericRecord> valueSerde = avroSerdes.valueSerde();

        KStream<String, GenericRecord> source = builder.stream(cfg.getSourceTopic(), Consumed.with(keySerde, valueSerde));

        KStream<String, RoutedRecord> routed = source.process(
                () -> new PipelineRecordProcessor(cfg, pipelineSchemaCache, schemaEvolutionHandler,
                        validatorsInOrder, piiFilter, messageProcessor, alertService),
                Named.as(cfg.getPipelineId() + "-process"));

        String branchPrefix = cfg.getPipelineId() + "-branch-";
        Map<String, KStream<String, RoutedRecord>> branches = routed.split(Named.as(branchPrefix))
                .branch((key, value) -> value.destination() == RoutedRecord.Destination.VALID, Branched.as("valid"))
                .branch((key, value) -> value.destination() == RoutedRecord.Destination.REJECT, Branched.as("reject"))
                .noDefaultBranch();

        branches.get(branchPrefix + "valid")
                .mapValues(RoutedRecord::record)
                .to(cfg.getValidTopic(), Produced.with(keySerde, valueSerde));

        branches.get(branchPrefix + "reject")
                .mapValues(RoutedRecord::record)
                .to(cfg.getRejectTopic(), Produced.with(keySerde, valueSerde));
    }
}
