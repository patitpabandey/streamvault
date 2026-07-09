package com.bank.streamvault.preprocessor.serialization;

import com.bank.streamvault.preprocessor.config.StreamVaultProperties;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serde;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 *
 * Wires the Confluent GenericAvroSerde against the shared Schema Registry
 * (Section 1.3 / 12.1). One Serde instance serves every pipeline's source,
 * valid, reject and DLQ topics — the wire format is always GenericRecord,
 * never a per-pipeline compiled class, which is exactly what keeps the
 * Preprocessor 100% generic across business areas (Section 6).
 */
@Component
public class AvroSerdes {

    private final StreamVaultProperties properties;

    public AvroSerdes(StreamVaultProperties properties) {
        this.properties = properties;
    }

    /** value Serde — isKey = false. */
    public Serde<GenericRecord> valueSerde() {
        return buildSerde(false);
    }

    /** key Serde — isKey = true. Source/valid/reject topics are keyed by record_id (nullable String
     *  in practice; no pipeline_config field designates a Kafka message key so this stays a plain
     *  Avro GenericRecord serde for symmetry, but see topology.TopologyBuilder for the actual
     *  String key Serde used — keys in this pipeline are never business-key-typed. */
    public Serde<GenericRecord> keySerde() {
        return buildSerde(true);
    }

    private Serde<GenericRecord> buildSerde(boolean isKey) {
        GenericAvroSerde serde = new GenericAvroSerde();
        serde.configure(Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, properties.getKafka().getSchemaRegistryUrl()
        ), isKey);
        return serde;
    }
}
