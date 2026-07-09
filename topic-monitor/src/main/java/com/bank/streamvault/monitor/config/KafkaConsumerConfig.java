package com.bank.streamvault.monitor.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka consumer wiring for the Topic Monitor.
 *
 * Deliberately uses ByteArrayDeserializer for BOTH key and value on the
 * header-counting consumer factory: Section 11 is explicit that the Topic
 * Monitor reads headers only (pipeline_id, source_batch_id,
 * source_partition, source_offset) and never deserializes the Avro payload
 * — this is what keeps the component business-area-agnostic and cheap.
 *
 * No static membership / group.instance.id here (unlike the Preprocessor,
 * Section 7.2) — the Topic Monitor only needs at-least-once header counting,
 * not exactly-once stream state, so normal rebalancing on pod restart is
 * fine (a small amount of double-counting across a rebalance boundary is
 * acceptable given the additive-upsert design; see consumer.CountAccumulator).
 */
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConsumerFactory<byte[], byte[]> headerCountingConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            MonitorProperties monitorProperties) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, monitorProperties.consumerGroupId());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        // At-least-once: offsets are committed by the container on a fixed
        // time cadence (see MonitorContainerFactory / ContainerProperties
        // AckMode.TIME), decoupled from the Snowflake upsert cadence.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Only see committed records from the Preprocessor's exactly_once_v2
        // transactional producer on valid/reject topics; harmless no-op for
        // the non-transactional source topic.
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 2000);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    /**
     * Separate consumer factory for the shared control topic
     * (streamvault.batch.manifest), which carries a small JSON payload
     * (Section 4.2) rather than header-only Avro envelopes. Uses the same
     * consumer group id as the header-counting consumer for this instance's
     * scope, so it is still an "own consumer group" per Section 11 bullet 1
     * — no third group is introduced.
     */
    @Bean
    public ConsumerFactory<String, String> manifestConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            MonitorProperties monitorProperties) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, monitorProperties.consumerGroupId());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new DefaultKafkaConsumerFactory<>(props);
    }
}
