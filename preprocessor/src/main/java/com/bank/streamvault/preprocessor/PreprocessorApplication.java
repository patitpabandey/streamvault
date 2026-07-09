package com.bank.streamvault.preprocessor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 *
 * Entry point for one StreamVault Preprocessor EKS Deployment (Section 7.3):
 * this JVM serves exactly one pipeline_group (GROUP_NAME env var), reading
 * CONFIG.PIPELINE_CONFIG / CONFIG.PIPELINE_SCHEMA_CONFIG at startup
 * (config.PipelineConfigLoader) and running one Kafka Streams application
 * (topology.StreamsLifecycleManager) containing one sub-topology per active
 * pipeline in that group.
 */
@SpringBootApplication
public class PreprocessorApplication {

    public static void main(String[] args) {
        SpringApplication.run(PreprocessorApplication.class, args);
    }
}
