package com.bank.streamvault.preprocessor.topology;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.config.StreamVaultProperties;
import com.bank.streamvault.preprocessor.retry.DlqDeserializationExceptionHandler;
import com.bank.streamvault.preprocessor.retry.RetryProductionExceptionHandler;
import com.bank.streamvault.preprocessor.retry.UncaughtExceptionConfig;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.Properties;

/**
 *
 * Owns the ONE KafkaStreams instance for this pod (one application.id per
 * pipeline_group, Section 7.3). Applies every non-negotiable setting of
 * Section 7.2 verbatim, registers the REPLACE_THREAD uncaught-exception
 * handler and a StateListener for readiness (StreamsHealthIndicator reads
 * {@link #currentState()}), and starts only after the Spring context
 * (including PipelineConfigLoader's first successful load) is fully up.
 */
@Slf4j
@Component
public class StreamsLifecycleManager {

    private final StreamVaultProperties properties;
    private final TopologyBuilder topologyBuilder;
    private final UncaughtExceptionConfig uncaughtExceptionConfig;
    private final AlertService alertService;

    private volatile KafkaStreams streams;

    public StreamsLifecycleManager(StreamVaultProperties properties,
                                    TopologyBuilder topologyBuilder,
                                    UncaughtExceptionConfig uncaughtExceptionConfig,
                                    AlertService alertService) {
        this.properties = properties;
        this.topologyBuilder = topologyBuilder;
        this.uncaughtExceptionConfig = uncaughtExceptionConfig;
        this.alertService = alertService;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        Topology topology = topologyBuilder.build();
        Properties streamsProps = buildStreamsProperties();

        this.streams = new KafkaStreams(topology, streamsProps);
        this.streams.setUncaughtExceptionHandler(uncaughtExceptionConfig);
        this.streams.setStateListener((newState, oldState) -> {
            log.info("KafkaStreams state transition: {} -> {}", oldState, newState);
            if (newState == KafkaStreams.State.ERROR) {
                alertService.raise("StreamsLifecycleManager",
                        "KafkaStreams entered ERROR state for group '" + properties.getGroupName() + "'");
            }
        });
        this.streams.start();
        log.info("KafkaStreams started for group '{}' with application.id '{}'",
                properties.getGroupName(), applicationId());
    }

    private Properties buildStreamsProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getKafka().getBootstrapServers());
        props.put(StreamsConfig.STATE_DIR_CONFIG, properties.getStreams().getStateDir());

        // ---- Section 7.2 non-negotiable settings, verbatim ----
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.consumerPrefix("group.instance.id"), groupInstanceId());
        props.put(StreamsConfig.consumerPrefix("session.timeout.ms"), properties.getStreams().getSessionTimeoutMs());
        props.put(StreamsConfig.consumerPrefix("heartbeat.interval.ms"), properties.getStreams().getHeartbeatIntervalMs());
        props.put(StreamsConfig.producerPrefix("acks"), "all");
        props.put(StreamsConfig.producerPrefix("enable.idempotence"), true);
        props.put(StreamsConfig.producerPrefix("max.block.ms"), properties.getStreams().getProducerMaxBlockMsDefault());
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, properties.getStreams().getNumStreamThreads());
        props.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, DlqDeserializationExceptionHandler.class);
        props.put(StreamsConfig.DEFAULT_PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG, RetryProductionExceptionHandler.class);
        // ---------------------------------------------------------

        return props;
    }

    private String applicationId() {
        return properties.getStreams().getApplicationIdPrefix() + "-" + properties.getGroupName();
    }

    /** Pattern: streamvault-pre-<group>-${HOSTNAME} (Section 7.2 static membership). */
    private String groupInstanceId() {
        String hostname = System.getenv("HOSTNAME");
        if (hostname == null || hostname.isBlank()) {
            try {
                hostname = InetAddress.getLocalHost().getHostName();
            } catch (UnknownHostException e) {
                hostname = "unknown-host";
            }
        }
        return "streamvault-pre-" + properties.getGroupName() + "-" + hostname;
    }

    public KafkaStreams.State currentState() {
        return streams != null ? streams.state() : KafkaStreams.State.CREATED;
    }

    public KafkaStreams kafkaStreams() {
        return streams;
    }

    @PreDestroy
    public void stop() {
        if (streams != null) {
            log.info("Stopping KafkaStreams for group '{}'", properties.getGroupName());
            streams.close(Duration.ofSeconds(30));
        }
    }
}
