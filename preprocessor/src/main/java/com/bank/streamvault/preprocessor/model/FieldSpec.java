package com.bank.streamvault.preprocessor.model;

import lombok.Builder;
import lombok.Value;

import java.util.List;
import java.util.Set;

/**
 *
 * One row of CONFIG.PIPELINE_SCHEMA_CONFIG for a single (pipeline_id,
 * field_name) — the ONLY thing the Preprocessor's validation/PII/schema-
 * evolution logic ever consults about a business field. Never hardcode a
 * business field name anywhere else: every field-aware decision (nullability,
 * type/length/range, allow-list, PII stripping) is driven by the FieldSpec
 * list cached per pipeline_id in cache.PipelineSchemaCache.
 */
@Value
@Builder
public class FieldSpec {

    String fieldName;
    int fieldOrder;

    /** Canonical StreamVault type: STRING|INT|LONG|DOUBLE|BOOLEAN|DATE|TIMESTAMP */
    DataType dataType;

    boolean nullable;
    boolean pii;
    boolean cde;
    boolean businessKey;

    Long maxLength;
    Double minValue;
    Double maxValue;

    /** Parsed from the comma-separated ALLOWED_VALUES column; empty = unrestricted. */
    Set<String> allowedValues;

    String catalogVersion;

    public boolean hasAllowedValues() {
        return allowedValues != null && !allowedValues.isEmpty();
    }

    public enum DataType {
        STRING, INT, LONG, DOUBLE, BOOLEAN, DATE, TIMESTAMP;

        public static DataType fromConfigValue(String raw) {
            return DataType.valueOf(raw.trim().toUpperCase());
        }
    }

    /** Ordering used everywhere a deterministic field order is needed (Avro schema build, etc.). */
    public static final java.util.Comparator<FieldSpec> BY_FIELD_ORDER =
            java.util.Comparator.comparingInt(FieldSpec::getFieldOrder);

    public static List<FieldSpec> sorted(List<FieldSpec> specs) {
        return specs.stream().sorted(BY_FIELD_ORDER).toList();
    }
}
