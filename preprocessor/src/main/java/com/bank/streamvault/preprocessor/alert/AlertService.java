package com.bank.streamvault.preprocessor.alert;

import com.bank.streamvault.preprocessor.config.StreamVaultProperties;
import com.bank.streamvault.preprocessor.model.RejectReason;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;

import java.time.Instant;
import java.util.Properties;

/**
 *
 * Fires every alert-only or informational condition in Section 7.4/7.5:
 * PII_FIELD_PRESENT, SCHEMA_EVOLUTION_UNKNOWN, stale reference-cache retained,
 * pipeline skipped (ACL / no schema specs), retry exhaustion, etc.
 *
 * Publishes to TWO sinks so both consumers of "alerts" in this architecture
 * are served:
 *  - the shared Kafka topic {@code streamvault.alerts} (Section 5.1) — for any
 *    in-cluster consumer (Topic Monitor, dashboards) that reads structured
 *    alert events without needing AWS creds
 *  - an SNS topic — for immediate ops paging / fan-out outside the cluster
 *
 * The SNS topic ARN is never hardcoded: it is either supplied directly via
 * streamvault.alert.sns-topic-arn (env-injected, non-secret) or resolved at
 * startup from AWS Secrets Manager via streamvault.alert.sns-topic-arn-secret-id
 * — no secret values ever appear in code or yaml.
 */
@Slf4j
@Service
public class AlertService {

    private final StreamVaultProperties properties;
    private final SnsClient snsClient;
    private final SecretsManagerClient secretsManagerClient;

    private volatile String resolvedSnsTopicArn;
    private KafkaProducer<String, String> alertProducer;

    public AlertService(StreamVaultProperties properties,
                         SnsClient snsClient,
                         SecretsManagerClient secretsManagerClient) {
        this.properties = properties;
        this.snsClient = snsClient;
        this.secretsManagerClient = secretsManagerClient;
    }

    @PostConstruct
    public void init() {
        this.resolvedSnsTopicArn = resolveSnsTopicArn();

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getKafka().getBootstrapServers());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        producerProps.put(ProducerConfig.CLIENT_ID_CONFIG, "streamvault-alert-producer-" + properties.getGroupName());
        this.alertProducer = new KafkaProducer<>(producerProps);
    }

    private String resolveSnsTopicArn() {
        if (properties.getAlert().getSnsTopicArnSecretId() != null
                && !properties.getAlert().getSnsTopicArnSecretId().isBlank()) {
            try {
                return secretsManagerClient.getSecretValue(GetSecretValueRequest.builder()
                                .secretId(properties.getAlert().getSnsTopicArnSecretId())
                                .build())
                        .secretString();
            } catch (Exception e) {
                log.warn("Could not resolve SNS topic ARN from Secrets Manager secret '{}': {}",
                        properties.getAlert().getSnsTopicArnSecretId(), e.getMessage());
            }
        }
        return properties.getAlert().getSnsTopicArn();
    }

    /** Reject-code driven alert (PII_FIELD_PRESENT / SCHEMA_EVOLUTION_UNKNOWN / any alert-only reason). */
    public void raise(String pipelineId, RejectReason reason, String detail) {
        String message = String.format(
                "{\"pipelineId\":\"%s\",\"group\":\"%s\",\"code\":\"%s\",\"meaning\":\"%s\",\"detail\":\"%s\",\"ts\":\"%s\"}",
                safe(pipelineId), safe(properties.getGroupName()), reason.name(), reason.meaning(), safe(detail), Instant.now());
        publish(pipelineId, message);
    }

    /** Generic operational alert (authorization failure, stale cache, retry exhaustion, missing schema specs, ...). */
    public void raise(String component, String message) {
        String payload = String.format(
                "{\"component\":\"%s\",\"group\":\"%s\",\"message\":\"%s\",\"ts\":\"%s\"}",
                safe(component), safe(properties.getGroupName()), safe(message), Instant.now());
        publish(component, payload);
    }

    private void publish(String key, String payload) {
        log.warn("ALERT [{}]: {}", key, payload);
        try {
            if (alertProducer != null && properties.getKafka().getAlertsTopic() != null) {
                alertProducer.send(new ProducerRecord<>(properties.getKafka().getAlertsTopic(), key, payload));
            }
        } catch (Exception e) {
            log.error("Failed to publish alert to Kafka topic {}: {}", properties.getKafka().getAlertsTopic(), e.getMessage());
        }
        try {
            if (resolvedSnsTopicArn != null && !resolvedSnsTopicArn.isBlank()) {
                snsClient.publish(PublishRequest.builder()
                        .topicArn(resolvedSnsTopicArn)
                        .message(payload)
                        .subject("StreamVault alert: " + key)
                        .build());
            }
        } catch (Exception e) {
            log.error("Failed to publish alert to SNS topic {}: {}", resolvedSnsTopicArn, e.getMessage());
        }
    }

    private static String safe(String s) {
        return s == null ? "" : s.replace("\"", "'");
    }

    @PreDestroy
    public void shutdown() {
        if (alertProducer != null) {
            alertProducer.close();
        }
    }
}
