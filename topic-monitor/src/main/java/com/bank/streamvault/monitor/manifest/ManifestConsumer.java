package com.bank.streamvault.monitor.manifest;

import com.bank.streamvault.monitor.config.MonitorProperties;
import com.bank.streamvault.monitor.config.PipelineConfigLoader;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.stereotype.Component;

/**
 * README Section 11 deliverable: consumes the shared control topic
 * streamvault.batch.manifest and inserts MONITOR.BATCH_MANIFEST rows with
 * STATUS='PENDING' and the expected_count.
 *
 * streamvault.batch.manifest is shared across ALL pipelines regardless of
 * pipeline_group (Section 5.1), but there are only two monitor consumer
 * groups (Section 11 bullet 1: streamvault-monitor-platinum,
 * streamvault-monitor-standard) — not a third one dedicated to the
 * manifest. Each monitor scope's own consumer group therefore receives
 * EVERY manifest message (its own independent, full view of the topic) and
 * filters to just the pipelines in its scope via
 * {@link PipelineConfigLoader#isInScope(String)}; the other scope's monitor
 * group filters to the complementary set. This keeps the "own consumer
 * group per Section 11 bullet 1" contract intact without introducing a
 * third group, at the cost of every manifest message being deserialized
 * (cheaply — it's a small JSON control message) by both scopes.
 */
@Slf4j
@Component
public class ManifestConsumer {

    private static final String MANIFEST_TOPIC = "streamvault.batch.manifest";

    private final ConsumerFactory<String, String> consumerFactory;
    private final MonitorProperties properties;
    private final PipelineConfigLoader pipelineConfigLoader;
    private final ManifestRepository manifestRepository;
    private final ObjectMapper objectMapper = new ObjectMapper();

    private ConcurrentMessageListenerContainer<String, String> container;

    public ManifestConsumer(ConsumerFactory<String, String> manifestConsumerFactory,
                             MonitorProperties properties,
                             PipelineConfigLoader pipelineConfigLoader,
                             ManifestRepository manifestRepository) {
        this.consumerFactory = manifestConsumerFactory;
        this.properties = properties;
        this.pipelineConfigLoader = pipelineConfigLoader;
        this.manifestRepository = manifestRepository;
    }

    @PostConstruct
    public void start() {
        ContainerProperties containerProps = new ContainerProperties(MANIFEST_TOPIC);
        containerProps.setGroupId(properties.consumerGroupId());
        containerProps.setAckMode(ContainerProperties.AckMode.RECORD);
        containerProps.setMessageListener((org.springframework.kafka.listener.MessageListener<String, String>) this::onMessage);

        container = new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
        container.setBeanName("manifestContainer-" + properties.getGroup());
        container.start();

        log.info("ManifestConsumer started: group={} consumerGroupId={} topic={}",
                properties.getGroup(), properties.consumerGroupId(), MANIFEST_TOPIC);
    }

    @PreDestroy
    public void stop() {
        if (container != null) {
            container.stop();
        }
    }

    private void onMessage(ConsumerRecord<String, String> record) {
        ManifestMessage message;
        try {
            message = objectMapper.readValue(record.value(), ManifestMessage.class);
        } catch (Exception e) {
            log.error("Unparsable manifest message at offset {}: {}", record.offset(), e.getMessage(), e);
            return;
        }

        if (!pipelineConfigLoader.isInScope(message.pipelineId())) {
            // Belongs to the other monitor scope (e.g. this instance is 'platinum'
            // and the manifest is for a standard-a/standard-b pipeline) — ignored,
            // the other scope's ManifestConsumer will process it.
            return;
        }

        manifestRepository.insertPending(message);
    }
}
