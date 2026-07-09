package com.bank.streamvault.preprocessor.health;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.topology.StreamsLifecycleManager;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.ThreadMetadata;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 *
 * Polls KafkaStreams' per-StreamThread state (Section 7.4 "Thread dies" /
 * REPLACE_THREAD). REPLACE_THREAD already keeps the application self-healing
 * without any action from this class — its job is purely observability: log
 * and alert if a thread is ever seen DEAD (which should be transient, since
 * a replacement is spun up automatically) so a pattern of repeated thread
 * death is visible to ops rather than silently masked.
 */
@Slf4j
@Component
public class ThreadHealthMonitor {

    private final StreamsLifecycleManager streamsLifecycleManager;
    private final AlertService alertService;
    private final AtomicBoolean anyThreadEverDead = new AtomicBoolean(false);

    public ThreadHealthMonitor(StreamsLifecycleManager streamsLifecycleManager, AlertService alertService) {
        this.streamsLifecycleManager = streamsLifecycleManager;
        this.alertService = alertService;
    }

    @Scheduled(fixedDelay = 30000)
    public void checkThreads() {
        KafkaStreams streams = streamsLifecycleManager.kafkaStreams();
        if (streams == null) {
            return;
        }
        Set<ThreadMetadata> threads = streams.metadataForLocalThreads();
        for (ThreadMetadata thread : threads) {
            if ("DEAD".equalsIgnoreCase(thread.threadState())) {
                anyThreadEverDead.set(true);
                log.error("StreamThread '{}' is DEAD — REPLACE_THREAD should reclaim its tasks automatically", thread.threadName());
                alertService.raise("ThreadHealthMonitor", "StreamThread '" + thread.threadName() + "' observed DEAD");
            }
        }
        log.debug("ThreadHealthMonitor: {} StreamThreads, states={}", threads.size(),
                threads.stream().map(ThreadMetadata::threadState).toList());
    }

    public boolean hasEverObservedDeadThread() {
        return anyThreadEverDead.get();
    }
}
