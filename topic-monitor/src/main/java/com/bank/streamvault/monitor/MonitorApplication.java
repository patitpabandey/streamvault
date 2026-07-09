package com.bank.streamvault.monitor;

import com.bank.streamvault.monitor.config.MonitorProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * StreamVault Topic Monitor — README Section 11.
 *
 * A single Docker image serves BOTH monitor scopes (platinum, standard);
 * which one a given pod runs as is selected entirely by the
 * streamvault.monitor.group property (env var MONITOR_GROUP), set per
 * Deployment in topic-monitor/k8s/deployment.yaml. This mirrors how the
 * Preprocessor's single image is parameterized by GROUP_NAME per its own
 * per-group Deployments (Section 7.3).
 */
@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(MonitorProperties.class)
public class MonitorApplication {

    public static void main(String[] args) {
        SpringApplication.run(MonitorApplication.class, args);
    }
}
