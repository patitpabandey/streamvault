package com.bank.streamvault.preprocessor.topology;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.authorization.TopicAuthorizationChecker;
import com.bank.streamvault.preprocessor.cache.AllowedValuesCache;
import com.bank.streamvault.preprocessor.cache.PipelineSchemaCache;
import com.bank.streamvault.preprocessor.config.PipelineConfigLoader;
import com.bank.streamvault.preprocessor.config.StreamVaultProperties;
import com.bank.streamvault.preprocessor.model.FieldSpec;
import com.bank.streamvault.preprocessor.model.PipelineConfig;
import com.bank.streamvault.preprocessor.model.RejectReason;
import com.bank.streamvault.preprocessor.processor.MessageProcessor;
import com.bank.streamvault.preprocessor.processor.PIIFilter;
import com.bank.streamvault.preprocessor.processor.SchemaEvolutionHandler;
import com.bank.streamvault.preprocessor.retry.DlqDeserializationExceptionHandler;
import com.bank.streamvault.preprocessor.serialization.AvroSerdes;
import com.bank.streamvault.preprocessor.testutil.AvroTestSupport;
import com.bank.streamvault.preprocessor.validation.BranchValidator;
import com.bank.streamvault.preprocessor.validation.CountryValidator;
import com.bank.streamvault.preprocessor.validation.MetadataValidator;
import com.bank.streamvault.preprocessor.validation.NullabilityValidator;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 *
 * Section 14 item 2: proves valid/reject/DLQ routing works identically for
 * two pipelines with completely different field sets — one
 * custody-position-shaped (account_key/branch_id/country_code/position_qty)
 * and one billing-shaped (invoice_id/fee_type/fee_amount) — using the SAME
 * TopologyBuilder/validators/processors with zero business-field-specific
 * code. All dependencies here are hand-wired (no Spring context, no real
 * JDBC/Schema-Registry/AWS) so the test runs standalone; the Avro Serde
 * talks to Confluent's in-JVM MockSchemaRegistryClient via the "mock://"
 * URL scheme it recognizes specifically for this purpose.
 */
class TopologyBuilderTest {

    private static final String CUSTODY_SOURCE = "streamvault.source.pipe_custody_pos_001";
    private static final String CUSTODY_VALID = "streamvault.valid.pipe_custody_pos_001";
    private static final String CUSTODY_REJECT = "streamvault.reject.pipe_custody_pos_001";
    private static final String CUSTODY_DLQ = "streamvault.dlq.pipe_custody_pos_001";

    private static final String BILLING_SOURCE = "streamvault.source.pipe_billing_invoice_001";
    private static final String BILLING_VALID = "streamvault.valid.pipe_billing_invoice_001";
    private static final String BILLING_REJECT = "streamvault.reject.pipe_billing_invoice_001";
    private static final String BILLING_DLQ = "streamvault.dlq.pipe_billing_invoice_001";

    private TopologyTestDriver testDriver;
    private Serde<GenericRecord> avroSerde;
    private AlertService alertService;

    private List<FieldSpec> custodyFields;
    private List<FieldSpec> billingFields;

    @BeforeEach
    void setUp() {
        alertService = Mockito.mock(AlertService.class);

        StreamVaultProperties properties = new StreamVaultProperties();
        properties.getKafka().setSchemaRegistryUrl("mock://topology-builder-test");
        AvroSerdes avroSerdes = new AvroSerdes(properties);
        avroSerde = avroSerdes.valueSerde();

        PipelineSchemaCache schemaCache = new PipelineSchemaCache(alertService);

        custodyFields = List.of(
                AvroTestSupport.field("source_batch_id", FieldSpec.DataType.STRING).fieldOrder(1).nullable(false).build(),
                AvroTestSupport.field("account_key", FieldSpec.DataType.STRING).fieldOrder(2).nullable(false).build(),
                AvroTestSupport.field("branch_id", FieldSpec.DataType.STRING).fieldOrder(3).nullable(false)
                        .allowedValues(Set.of("LON", "NYC")).build(),
                AvroTestSupport.field("country_code", FieldSpec.DataType.STRING).fieldOrder(4).nullable(false)
                        .allowedValues(Set.of("US", "GB")).build(),
                AvroTestSupport.field("client_name", FieldSpec.DataType.STRING).fieldOrder(5).nullable(true).pii(true).build(),
                AvroTestSupport.field("position_qty", FieldSpec.DataType.DOUBLE).fieldOrder(6).nullable(false).build()
        );
        billingFields = List.of(
                AvroTestSupport.field("source_batch_id", FieldSpec.DataType.STRING).fieldOrder(1).nullable(false).build(),
                AvroTestSupport.field("invoice_id", FieldSpec.DataType.STRING).fieldOrder(2).nullable(false).build(),
                AvroTestSupport.field("fee_type", FieldSpec.DataType.STRING).fieldOrder(3).nullable(false)
                        .allowedValues(Set.of("CUSTODY_FEE", "TRANSACTION_FEE")).build(),
                AvroTestSupport.field("fee_amount", FieldSpec.DataType.DOUBLE).fieldOrder(4).nullable(false).build(),
                AvroTestSupport.field("billing_contact_email", FieldSpec.DataType.STRING).fieldOrder(5).nullable(true).pii(true).build()
        );

        Map<String, List<FieldSpec>> snapshot = new LinkedHashMap<>();
        snapshot.put("PIPE_CUSTODY_POS_001", custodyFields);
        snapshot.put("PIPE_BILLING_INVOICE_001", billingFields);
        schemaCache.replaceAll(snapshot);

        PipelineConfig custodyConfig = pipelineConfig("PIPE_CUSTODY_POS_001", CUSTODY_SOURCE, CUSTODY_VALID, CUSTODY_REJECT, CUSTODY_DLQ);
        PipelineConfig billingConfig = pipelineConfig("PIPE_BILLING_INVOICE_001", BILLING_SOURCE, BILLING_VALID, BILLING_REJECT, BILLING_DLQ);

        PipelineConfigLoader pipelineConfigLoader = Mockito.mock(PipelineConfigLoader.class);
        Mockito.when(pipelineConfigLoader.activePipelines()).thenReturn(List.of(custodyConfig, billingConfig));

        Map<String, PipelineConfig> byTopic = new LinkedHashMap<>();
        byTopic.put(CUSTODY_SOURCE, custodyConfig);
        byTopic.put(BILLING_SOURCE, billingConfig);
        PipelineConfigLoader.setStaticStateForTesting(byTopic, alertService);

        TopicAuthorizationChecker authorizationChecker = Mockito.mock(TopicAuthorizationChecker.class);
        Mockito.when(authorizationChecker.hasReadAccess(Mockito.any())).thenReturn(true);

        AllowedValuesCache allowedValuesCache = new AllowedValuesCache();

        TopologyBuilder topologyBuilder = new TopologyBuilder(
                pipelineConfigLoader,
                schemaCache,
                authorizationChecker,
                avroSerdes,
                new SchemaEvolutionHandler(),
                new NullabilityValidator(),
                new MetadataValidator(allowedValuesCache),
                new BranchValidator(allowedValuesCache),
                new CountryValidator(allowedValuesCache),
                new PIIFilter(),
                new MessageProcessor(),
                alertService);

        Topology topology = topologyBuilder.build();

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "topology-builder-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, DlqDeserializationExceptionHandler.class);
        testDriver = new TopologyTestDriver(topology, props);
    }

    @AfterEach
    void tearDown() {
        if (testDriver != null) {
            testDriver.close();
        }
        PipelineConfigLoader.setStaticStateForTesting(Map.of(), null);
    }

    @Test
    void custodyPositionValidRecordIsEnvelopedAndPiiStripped() {
        TestInputTopic<String, GenericRecord> input = testDriver.createInputTopic(CUSTODY_SOURCE, Serdes.String().serializer(), avroSerde.serializer());
        TestOutputTopic<String, GenericRecord> validOutput = testDriver.createOutputTopic(CUSTODY_VALID, Serdes.String().deserializer(), avroSerde.deserializer());

        GenericRecord source = AvroTestSupport.record("CustodyPos", Map.of(
                "source_batch_id", "BATCH1",
                "account_key", "ACC1",
                "branch_id", "LON",
                "country_code", "GB",
                "client_name", "Jane Doe",
                "position_qty", 100.0
        ), custodyFields);
        input.pipeInput("k1", source);

        GenericRecord valid = validOutput.readValue();
        assertThat(valid.get("pipeline_id").toString()).isEqualTo("PIPE_CUSTODY_POS_001");
        assertThat(valid.get("account_key").toString()).isEqualTo("ACC1");
        assertThat(valid.get("client_name")).isNull(); // PII stripped
        assertThat(valid.get("source_partition")).isNotNull();
        Mockito.verify(alertService).raise(Mockito.eq("PIPE_CUSTODY_POS_001"), Mockito.eq(RejectReason.PII_FIELD_PRESENT), Mockito.anyString());
    }

    @Test
    void custodyPositionInvalidBranchIsRejected() {
        TestInputTopic<String, GenericRecord> input = testDriver.createInputTopic(CUSTODY_SOURCE, Serdes.String().serializer(), avroSerde.serializer());
        TestOutputTopic<String, GenericRecord> rejectOutput = testDriver.createOutputTopic(CUSTODY_REJECT, Serdes.String().deserializer(), avroSerde.deserializer());

        GenericRecord source = AvroTestSupport.record("CustodyPos", Map.of(
                "source_batch_id", "BATCH1",
                "account_key", "ACC2",
                "branch_id", "ZZZ", // not in allow-list
                "country_code", "GB",
                "position_qty", 50.0
        ), custodyFields);
        input.pipeInput("k2", source);

        GenericRecord reject = rejectOutput.readValue();
        assertThat(reject.get("reject_code").toString()).isEqualTo(RejectReason.BRANCH_ID_INVALID.name());
    }

    @Test
    void billingInvoiceValidRecordIsEnvelopedAndPiiStripped_differentFieldSetSameEngine() {
        TestInputTopic<String, GenericRecord> input = testDriver.createInputTopic(BILLING_SOURCE, Serdes.String().serializer(), avroSerde.serializer());
        TestOutputTopic<String, GenericRecord> validOutput = testDriver.createOutputTopic(BILLING_VALID, Serdes.String().deserializer(), avroSerde.deserializer());

        GenericRecord source = AvroTestSupport.record("Billing", Map.of(
                "source_batch_id", "BATCH2",
                "invoice_id", "INV1",
                "fee_type", "CUSTODY_FEE",
                "fee_amount", 42.5,
                "billing_contact_email", "client@example.com"
        ), billingFields);
        input.pipeInput("k3", source);

        GenericRecord valid = validOutput.readValue();
        assertThat(valid.get("pipeline_id").toString()).isEqualTo("PIPE_BILLING_INVOICE_001");
        assertThat(valid.get("invoice_id").toString()).isEqualTo("INV1");
        assertThat(valid.get("billing_contact_email")).isNull(); // PII stripped
    }

    @Test
    void billingInvoiceInvalidFeeTypeIsRejected() {
        TestInputTopic<String, GenericRecord> input = testDriver.createInputTopic(BILLING_SOURCE, Serdes.String().serializer(), avroSerde.serializer());
        TestOutputTopic<String, GenericRecord> rejectOutput = testDriver.createOutputTopic(BILLING_REJECT, Serdes.String().deserializer(), avroSerde.deserializer());

        GenericRecord source = AvroTestSupport.record("Billing", Map.of(
                "source_batch_id", "BATCH2",
                "invoice_id", "INV2",
                "fee_type", "BOGUS_FEE",
                "fee_amount", 10.0
        ), billingFields);
        input.pipeInput("k4", source);

        GenericRecord reject = rejectOutput.readValue();
        assertThat(reject.get("reject_code").toString()).isEqualTo(RejectReason.METADATA_VALIDATION_FAILED.name());
    }

    @Test
    void corruptAvroBytesAreRoutedThroughTheDeserializationHandlerNotCrashingTheThread() {
        TestInputTopic<String, byte[]> rawInput = testDriver.createInputTopic(CUSTODY_SOURCE, Serdes.String().serializer(), Serdes.ByteArray().serializer());

        rawInput.pipeInput("poison-key", "not-a-valid-avro-payload".getBytes());

        // DESERIALIZE_FAIL alert fired for the owning pipeline; stream keeps running (no exception propagated).
        Mockito.verify(alertService).raise(Mockito.eq("PIPE_CUSTODY_POS_001"), Mockito.eq(RejectReason.DESERIALIZE_FAIL), Mockito.anyString());
        assertThat(testDriver.getAllStateStores()).isNotNull(); // driver still alive/usable after the poison record
    }

    private PipelineConfig pipelineConfig(String id, String source, String valid, String reject, String dlq) {
        return PipelineConfig.builder()
                .pipelineId(id)
                .pipelineName(id)
                .businessArea("TEST")
                .pipelineGroup("standard-a")
                .sourceTopic(source)
                .validTopic(valid)
                .rejectTopic(reject)
                .dlqTopic(dlq)
                .sourceSchemaSubject(source + "-value")
                .validSchemaSubject(valid + "-value")
                .rejectSchemaSubject(reject + "-value")
                .businessKeyColumn("ACCOUNT_KEY")
                .sourcePartitionCount(12)
                .maxRetryAttempts(3)
                .retryBackoffMs(1000)
                .producerTimeoutMs(30000)
                .clientTier("STANDARD")
                .volumeStddevThreshold(3.0)
                .volumeLookbackDays(30)
                .slaSeconds(120)
                .active(true)
                .build();
    }
}
