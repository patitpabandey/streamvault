package com.bank.streamvault.preprocessor.retry;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.config.PipelineConfigLoader;
import com.bank.streamvault.preprocessor.model.PipelineConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.errors.ProductionExceptionHandler;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 *
 * Section 7.4 "Producer timeout": retry backoff 1s/2s/4s... (config per
 * pipeline: max_retry_attempts / retry_backoff_ms from CONFIG.PIPELINE_CONFIG),
 * then abort, record -> DLQ, alert.
 *
 * RESOLVED AMBIGUITY: one Kafka Streams application instance = one
 * application.id = one EOS-v2 producer per StreamThread, shared by every
 * pipeline's sub-topology in this group (Section 7.3) — so retry_backoff_ms/
 * max_retry_attempts genuinely cannot be applied as literal per-pipeline
 * `retries` / `retry.backoff.ms` PRODUCER configs (those are global to the
 * app instance). By the time Kafka Streams' own internal producer retries
 * are exhausted and this handler is invoked, this handler resolves the
 * failing record's target topic back to its owning PipelineConfig and
 * applies THAT pipeline's backoff schedule as a bounded, blocking
 * "pause-then-one-more-attempt" loop using a small side (non-transactional)
 * sender, up to max_retry_attempts times. If that recovers, the record is
 * delivered and processing continues untouched. If it never recovers, the
 * raw bytes are written to the pipeline's DLQ topic via the same side
 * sender, an alert fires, and CONTINUE is returned so the main
 * transactional task is not aborted needlessly (the record is not lost —
 * it is preserved in DLQ). Only if the DLQ write itself also fails do we
 * return FAIL, which aborts the transaction and lets REPLACE_THREAD /
 * pod-restart reprocess the record from its last committed source offset
 * (Section 7.4 "Thread dies" row) — the safe fallback when nothing else
 * could be delivered anywhere.
 *
 * The actual byte-send is behind the small {@link RecordSender} seam so
 * RetryProductionExceptionHandlerTest can exercise the backoff/DLQ/alert
 * logic deterministically with a fake sender, without a live Kafka broker.
 * Kafka Streams itself instantiates this class via a no-arg constructor
 * through StreamsConfig reflection, which then wires the real
 * KafkaProducer-backed sender in {@link #configure(Map)} — see
 * PipelineConfigLoader's "STATIC BRIDGE NOTE" for why static lookups are
 * used for PipelineConfig/AlertService here instead of constructor injection.
 *
 * API NOTE: implements the classic 2-arg
 * {@code handle(ProducerRecord, Exception)} method — the
 * {@code ErrorHandlerContext}-based 3-arg overload (KIP-1034) was only added
 * in Kafka Streams 3.9; Section 1.3 pins this app to Kafka Streams 3.7.x.
 */
@Slf4j
public class RetryProductionExceptionHandler implements ProductionExceptionHandler {

    /** Seam over "produce these bytes to this topic" so tests can fake it. */
    interface RecordSender {
        void send(String topic, byte[] key, byte[] value, long timeoutMs) throws Exception;
    }

    private final AtomicReference<RecordSender> sender = new AtomicReference<>();

    /** No-arg constructor used by Kafka Streams via reflection. */
    public RetryProductionExceptionHandler() {
    }

    /** Package-private constructor for unit tests. */
    RetryProductionExceptionHandler(RecordSender sender) {
        this.sender.set(sender);
    }

    @Override
    public ProductionExceptionHandlerResponse handle(ProducerRecord<byte[], byte[]> record,
                                                       Exception exception) {
        PipelineConfig pipelineConfig = PipelineConfigLoader.resolveByTopicStatic(record.topic());
        AlertService alertService = PipelineConfigLoader.alertServiceStatic();

        int maxRetryAttempts = pipelineConfig != null ? pipelineConfig.getMaxRetryAttempts() : 3;
        long backoffMs = pipelineConfig != null ? pipelineConfig.getRetryBackoffMs() : 1000L;
        String pipelineId = pipelineConfig != null ? pipelineConfig.getPipelineId() : "UNKNOWN";

        log.error("Production exception on topic={} for pipeline={}: {}", record.topic(), pipelineId, exception.getMessage());

        RecordSender activeSender = sender.get();
        if (activeSender == null) {
            log.error("No side sender configured — cannot retry or DLQ, failing the task for pipeline={}", pipelineId);
            if (alertService != null) {
                alertService.raise(pipelineId, "Production failure with no side sender available: " + exception.getMessage());
            }
            return ProductionExceptionHandlerResponse.FAIL;
        }

        for (int attempt = 1; attempt <= maxRetryAttempts; attempt++) {
            long backoff = backoffMs * (1L << (attempt - 1)); // 1x, 2x, 4x, ...
            try {
                Thread.sleep(backoff);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
            try {
                activeSender.send(record.topic(), record.key(), record.value(), Math.max(backoff, 1000L));
                log.info("Recovered production for pipeline={} on retry attempt {}/{}", pipelineId, attempt, maxRetryAttempts);
                return ProductionExceptionHandlerResponse.CONTINUE;
            } catch (Exception retryFailure) {
                log.warn("Retry attempt {}/{} failed for pipeline={} topic={}: {}",
                        attempt, maxRetryAttempts, pipelineId, record.topic(), retryFailure.getMessage());
            }
        }

        log.error("All {} retry attempts exhausted for pipeline={} topic={} — routing to DLQ", maxRetryAttempts, pipelineId, record.topic());
        try {
            if (pipelineConfig != null) {
                activeSender.send(pipelineConfig.getDlqTopic(), record.key(), record.value(), 10_000L);
            }
            if (alertService != null) {
                alertService.raise(pipelineId, "Producer timeout after " + maxRetryAttempts
                        + " retries, record routed to DLQ: " + exception.getMessage());
            }
            return ProductionExceptionHandlerResponse.CONTINUE;
        } catch (Exception dlqFailure) {
            log.error("Failed to route record to DLQ for pipeline={}: {} — aborting transaction", pipelineId, dlqFailure.getMessage());
            if (alertService != null) {
                alertService.raise(pipelineId, "Producer timeout AND DLQ write failed, aborting transaction: " + dlqFailure.getMessage());
            }
            return ProductionExceptionHandlerResponse.FAIL;
        }
    }

    @Override
    public void configure(Map<String, ?> configs) {
        Object bootstrap = configs.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG);
        if (bootstrap == null) {
            log.warn("bootstrap.servers not present in StreamsConfig — retry/DLQ side sender will not be created");
            return;
        }
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "streamvault-retry-side-producer");
        KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props);
        sender.set((topic, key, value, timeoutMs) ->
                producer.send(new ProducerRecord<>(topic, key, value)).get(timeoutMs, TimeUnit.MILLISECONDS));
    }
}
