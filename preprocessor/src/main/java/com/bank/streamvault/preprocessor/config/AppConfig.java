package com.bank.streamvault.preprocessor.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.sns.SnsClient;

import java.util.Properties;

/**
 *
 * Central bean wiring: binds StreamVaultProperties, enables the
 * @Scheduled cache-refresh jobs (PipelineConfigLoader / AllowedValuesCache),
 * and exposes the AWS clients used by AlertService and
 * TopicAuthorizationChecker. Credentials for both AWS clients and the
 * Snowflake JDBC DataSource (spring.datasource.*) are resolved by the
 * default provider chain / environment injected at deploy time via the
 * Secrets Store CSI driver (see preprocessor/k8s/*.yaml) — never hardcoded
 * or placed in application.yml.
 */
@Configuration
@EnableConfigurationProperties(StreamVaultProperties.class)
@EnableScheduling
public class AppConfig {

    @Bean
    public AdminClient kafkaAdminClient(StreamVaultProperties properties) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getKafka().getBootstrapServers());
        return AdminClient.create(props);
    }

    @Bean
    public SnsClient snsClient() {
        return SnsClient.create();
    }

    @Bean
    public SecretsManagerClient secretsManagerClient() {
        return SecretsManagerClient.create();
    }
}
