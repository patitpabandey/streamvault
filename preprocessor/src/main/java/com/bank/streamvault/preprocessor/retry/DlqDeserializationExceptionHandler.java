package com.bank.streamvault.preprocessor.retry;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.config.PipelineConfigLoader;
import com.bank.streamvault.preprocessor.model.PipelineConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.errors.DeserializationExceptionHandler;
import org.apache.kafka.streams.processor.ProcessorContext;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 *
 * NOTE ON SCOPE: Section 2's repo tree names only RetryProductionExceptionHandler
 * and UncaughtExceptionConfig under retry/. This class is an intentional
 * addition: Kafka's built-in LogAndContinueExceptionHandler (the literal
 * "default.deserialization.exception.handler: LogAndContinue" setting named
 * in Section 7.2) logs and drops a poison record — it does not route it to
 * the pipeline's DLQ topic. Section 7.1 step [1] and Section 7.4's "Poison
 * record" row both require the failed record to land on DLQ, so a custom
 * handler is unavoidable. It is configured in application.yml in place of
 * LogAndContinueExceptionHandler and behaves identically for logging, but
 * also republishes the raw, still-undeserializable bytes to the owning
 * pipeline's dlq_topic before returning CONTINUE so the stream thread is
 * never blocked or crashed by a single corrupt record.
 *
 * STATIC BRIDGE: Kafka Streams instantiates this class via a no-arg
 * constructor through StreamsConfig reflection, outside Spring's container —
 * see PipelineConfigLoader's "STATIC BRIDGE NOTE" for why static lookups are
 * used here instead of constructor injection.
 */
@Slf4j
public class DlqDeserializationExceptionHandler implements DeserializationExceptionHandler {

    private final AtomicReference<KafkaProducer<byte[], byte[]>> dlqProducer = new AtomicReference<>();

    @Override
    public DeserializationHandlerResponse handle(ProcessorContext context,
                                                  ConsumerRecord<byte[], byte[]> record,
                                                  Exception exception) {
        String sourceTopic = record.topic();
        PipelineConfig pipelineConfig = PipelineConfigLoader.resolveByTopicStatic(sourceTopic);
        AlertService alertService = PipelineConfigLoader.alertServiceStatic();

        log.error("DESERIALIZE_FAIL on topic={} partition={} offset={}: {}",
                sourceTopic, record.partition(), record.offset(), exception.getMessage());

        if (pipelineConfig == null) {
            log.error("No PipelineConfig known for topic '{}' — cannot route poison record to a DLQ, dropping (LogAndContinue)", sourceTopic);
            if (alertService != null) {
                alertService.raise("DlqDeserializationExceptionHandler",
                        "DESERIALIZE_FAIL on unknown topic '" + sourceTopic + "', record dropped: " + exception.getMessage());
            }
            return DeserializationHandlerResponse.CONTINUE;
        }

        try {
            KafkaProducer<byte[], byte[]> producer = dlqProducer.get();
            if (producer != null) {
                producer.send(new ProducerRecord<>(pipelineConfig.getDlqTopic(), record.key(), record.value()));
            }
        } catch (Exception sendFailure) {
            log.error("Failed to route poison record to DLQ topic '{}': {}", pipelineConfig.getDlqTopic(), sendFailure.getMessage());
        }

        if (alertService != null) {
            alertService.raise(pipelineConfig.getPipelineId(),
                    com.bank.streamvault.preprocessor.model.RejectReason.DESERIALIZE_FAIL,
                    "partition=" + record.partition() + " offset=" + record.offset() + ": " + exception.getMessage());
        }
        return DeserializationHandlerResponse.CONTINUE;
    }

    @Override
    public void configure(Map<String, ?> configs) {
        Object bootstrap = configs.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG);
        if (bootstrap == null) {
            log.warn("bootstrap.servers not present in StreamsConfig — DLQ producer for poison records will not be created");
            return;
        }
        java.util.Properties props = new java.util.Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "streamvault-poison-dlq-producer");
        dlqProducer.set(new KafkaProducer<>(props));
    }
}
