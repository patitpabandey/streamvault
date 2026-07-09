package com.bank.streamvault.monitor.consumer;

import com.bank.streamvault.monitor.config.MonitorProperties;
import com.bank.streamvault.monitor.config.PipelineConfigLoader;
import com.bank.streamvault.monitor.model.TopicRole;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * README Section 11 deliverable: subscribes to source+valid+reject topics
 * across all active pipelines in this instance's group, reads ONLY Kafka
 * headers (no Avro deserialization), accumulates in-memory counts, and
 * upserts to MONITOR.RECON_COUNTS every {@code upsert-interval-ms}
 * (default 5s).
 *
 * The actual counting/accumulation logic lives in {@link CountAccumulator}
 * (framework-free, unit-testable in isolation); this class is just the
 * Kafka plumbing around it — container lifecycle, header parsing, and the
 * scheduled flush to Snowflake.
 */
@Slf4j
@Component
public class HeaderCountingConsumer {

    private final ConsumerFactory<byte[], byte[]> consumerFactory;
    private final PipelineConfigLoader pipelineConfigLoader;
    private final MonitorProperties properties;
    private final CountAccumulator accumulator;
    private final ReconCountsRepository reconCountsRepository;

    private ConcurrentMessageListenerContainer<byte[], byte[]> container;

    public HeaderCountingConsumer(ConsumerFactory<byte[], byte[]> headerCountingConsumerFactory,
                                   PipelineConfigLoader pipelineConfigLoader,
                                   MonitorProperties properties,
                                   CountAccumulator accumulator,
                                   ReconCountsRepository reconCountsRepository) {
        this.consumerFactory = headerCountingConsumerFactory;
        this.pipelineConfigLoader = pipelineConfigLoader;
        this.properties = properties;
        this.accumulator = accumulator;
        this.reconCountsRepository = reconCountsRepository;
    }

    @PostConstruct
    public void start() {
        List<String> topics = pipelineConfigLoader.topicsToConsume();
        if (topics.isEmpty()) {
            log.warn("No active pipelines in scope '{}' — header-counting container not started. "
                    + "This is expected only if CONFIG.PIPELINE_CONFIG has no active rows for this group yet.",
                    properties.getGroup());
            return;
        }

        ContainerProperties containerProps = new ContainerProperties(topics.toArray(new String[0]));
        containerProps.setGroupId(properties.consumerGroupId());
        containerProps.setAckMode(ContainerProperties.AckMode.TIME);
        containerProps.setAckTime(properties.getUpsertIntervalMs());
        containerProps.setMessageListener((org.springframework.kafka.listener.MessageListener<byte[], byte[]>) this::onMessage);

        container = new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
        container.setConcurrency(properties.getConsumerConcurrency());
        container.setBeanName("headerCountingContainer-" + properties.getGroup());
        container.start();

        log.info("HeaderCountingConsumer started: group={} consumerGroupId={} topics={}",
                properties.getGroup(), properties.consumerGroupId(), topics.size());
    }

    @PreDestroy
    public void stop() {
        if (container != null) {
            container.stop();
        }
    }

    private void onMessage(ConsumerRecord<byte[], byte[]> record) {
        TopicRole role = TopicRole.fromTopicName(record.topic());
        if (role == null) {
            log.warn("Unrecognized topic '{}' delivered to header-counting container — ignoring", record.topic());
            return;
        }

        EnvelopeHeaders.Parsed parsed = EnvelopeHeaders.parse(record);
        if (parsed == null) {
            log.warn("Record on topic={} partition={} offset={} is missing/unparsable envelope headers — "
                            + "cannot attribute to a batch, skipping (this record will not be reflected in RECON_COUNTS)",
                    record.topic(), record.partition(), record.offset());
            return;
        }

        accumulator.record(parsed.pipelineId(), parsed.sourceBatchId(), role, parsed.sourcePartition(), parsed.sourceOffset());
    }

    /**
     * Flush accumulated deltas to MONITOR.RECON_COUNTS. Runs on its own
     * fixed-rate schedule, intentionally decoupled from the container's
     * Kafka offset-commit cadence (both default to the same
     * upsert-interval-ms, but they are two independent timers — see
     * KafkaConsumerConfig and ReconCountDelta for why a small overlap window
     * on crash/restart is acceptable here).
     */
    @Scheduled(fixedDelayString = "${streamvault.monitor.upsert-interval-ms:5000}")
    public void flush() {
        List<ReconCountDelta> deltas = accumulator.drainDeltas();
        if (!deltas.isEmpty()) {
            reconCountsRepository.upsertAll(deltas);
        }
    }
}
