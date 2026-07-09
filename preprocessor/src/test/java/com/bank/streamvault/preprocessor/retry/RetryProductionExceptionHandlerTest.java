package com.bank.streamvault.preprocessor.retry;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.config.PipelineConfigLoader;
import com.bank.streamvault.preprocessor.model.PipelineConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.streams.errors.ProductionExceptionHandler.ProductionExceptionHandlerResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 *
 * Exercises Section 7.4's "Producer timeout: retry backoff ... then abort
 * txn, record -> DLQ, alert" behaviour via the package-private RecordSender
 * seam (see RetryProductionExceptionHandler's javadoc "RESOLVED AMBIGUITY")
 * so no live Kafka broker is needed. Uses tiny retry_backoff_ms values from
 * the fake PipelineConfig to keep the (real, blocking) backoff sleeps short.
 */
class RetryProductionExceptionHandlerTest {

    private static final String VALID_TOPIC = "streamvault.valid.pipe_test_001";
    private static final String DLQ_TOPIC = "streamvault.dlq.pipe_test_001";

    @AfterEach
    void resetStaticBridge() {
        PipelineConfigLoader.setStaticStateForTesting(Map.of(), null);
    }

    @Test
    void recoversOnFirstRetryAttempt() {
        AlertService alertService = Mockito.mock(AlertService.class);
        registerPipeline(alertService);

        List<String> sentTopics = new ArrayList<>();
        RetryProductionExceptionHandler handler = new RetryProductionExceptionHandler(
                (topic, key, value, timeoutMs) -> sentTopics.add(topic));

        ProductionExceptionHandlerResponse response = handler.handle(
                new ProducerRecord<>(VALID_TOPIC, "k".getBytes(), "v".getBytes()),
                new RuntimeException("simulated timeout"));

        assertThat(response).isEqualTo(ProductionExceptionHandlerResponse.CONTINUE);
        assertThat(sentTopics).containsExactly(VALID_TOPIC);
        Mockito.verifyNoInteractions(alertService);
    }

    @Test
    void exhaustsRetriesThenSucceedsWritingToDlqAndAlerts() {
        AlertService alertService = Mockito.mock(AlertService.class);
        registerPipeline(alertService);

        AtomicInteger attempts = new AtomicInteger(0);
        List<String> sentTopics = new ArrayList<>();
        RetryProductionExceptionHandler handler = new RetryProductionExceptionHandler((topic, key, value, timeoutMs) -> {
            sentTopics.add(topic);
            if (topic.equals(VALID_TOPIC)) {
                attempts.incrementAndGet();
                throw new RuntimeException("still failing");
            }
            // DLQ write succeeds
        });

        ProductionExceptionHandlerResponse response = handler.handle(
                new ProducerRecord<>(VALID_TOPIC, "k".getBytes(), "v".getBytes()),
                new RuntimeException("simulated timeout"));

        assertThat(response).isEqualTo(ProductionExceptionHandlerResponse.CONTINUE);
        assertThat(attempts.get()).isEqualTo(2); // max_retry_attempts for the fake pipeline
        assertThat(sentTopics).containsExactly(VALID_TOPIC, VALID_TOPIC, DLQ_TOPIC);
        Mockito.verify(alertService).raise(Mockito.eq("PIPE_TEST_001"), Mockito.anyString());
    }

    @Test
    void failsTaskWhenBothRetryAndDlqWriteFail() {
        AlertService alertService = Mockito.mock(AlertService.class);
        registerPipeline(alertService);

        RetryProductionExceptionHandler handler = new RetryProductionExceptionHandler((topic, key, value, timeoutMs) -> {
            throw new RuntimeException("broker unreachable");
        });

        ProductionExceptionHandlerResponse response = handler.handle(
                new ProducerRecord<>(VALID_TOPIC, "k".getBytes(), "v".getBytes()),
                new RuntimeException("simulated timeout"));

        assertThat(response).isEqualTo(ProductionExceptionHandlerResponse.FAIL);
        Mockito.verify(alertService).raise(Mockito.eq("PIPE_TEST_001"), Mockito.contains("DLQ write failed"));
    }

    private void registerPipeline(AlertService alertService) {
        PipelineConfig config = PipelineConfig.builder()
                .pipelineId("PIPE_TEST_001")
                .validTopic(VALID_TOPIC)
                .dlqTopic(DLQ_TOPIC)
                .maxRetryAttempts(2)
                .retryBackoffMs(1L) // keep the real Thread.sleep backoff in this test near-instant
                .build();
        PipelineConfigLoader.setStaticStateForTesting(Map.of(VALID_TOPIC, config), alertService);
    }
}
