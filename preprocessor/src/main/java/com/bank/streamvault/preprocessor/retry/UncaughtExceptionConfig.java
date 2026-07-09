package com.bank.streamvault.preprocessor.retry;

import com.bank.streamvault.preprocessor.alert.AlertService;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.springframework.stereotype.Component;

/**
 *
 * Section 7.2 non-negotiable setting: uncaught exception handler ->
 * REPLACE_THREAD. Section 7.4 "Thread dies": a new thread in the same pod
 * reclaims the same tasks; the open transaction is aborted and reprocessed
 * from the last committed offset — no data is lost. This is the ONLY
 * response this handler ever returns; StreamsLifecycleManager registers it
 * via KafkaStreams#setUncaughtExceptionHandler at startup.
 */
@Slf4j
@Component
public class UncaughtExceptionConfig implements StreamsUncaughtExceptionHandler {

    private final AlertService alertService;

    public UncaughtExceptionConfig(AlertService alertService) {
        this.alertService = alertService;
    }

    @Override
    public StreamThreadExceptionResponse handle(Throwable throwable) {
        log.error("Uncaught StreamThread exception — replacing thread (open transaction aborted, will reprocess from last committed offset)", throwable);
        alertService.raise("UncaughtExceptionHandler",
                "StreamThread crashed and is being replaced: " + throwable.getMessage());
        return StreamThreadExceptionResponse.REPLACE_THREAD;
    }
}
