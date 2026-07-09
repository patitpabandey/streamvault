package com.bank.streamvault.preprocessor.health;

import com.bank.streamvault.preprocessor.topology.StreamsLifecycleManager;
import org.apache.kafka.streams.KafkaStreams;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/**
 *
 * Spring Boot Actuator HealthIndicator wired to KafkaStreams#state(). Used
 * by the k8s readiness probe (see preprocessor/k8s/*.yaml) so a pod is only
 * marked Ready once its Topology has actually reached RUNNING, and is taken
 * out of rotation (but not restarted) during REBALANCING — restarting a
 * rebalancing pod would only cause more churn.
 */
@Component
public class StreamsHealthIndicator implements HealthIndicator {

    private final StreamsLifecycleManager streamsLifecycleManager;

    public StreamsHealthIndicator(StreamsLifecycleManager streamsLifecycleManager) {
        this.streamsLifecycleManager = streamsLifecycleManager;
    }

    @Override
    public Health health() {
        KafkaStreams.State state = streamsLifecycleManager.currentState();
        Health.Builder builder = switch (state) {
            case RUNNING -> Health.up();
            case REBALANCING, CREATED -> Health.status("REBALANCING_OR_STARTING");
            case ERROR, PENDING_SHUTDOWN, NOT_RUNNING -> Health.down();
            default -> Health.unknown();
        };
        return builder.withDetail("kafkaStreamsState", state.name()).build();
    }
}
