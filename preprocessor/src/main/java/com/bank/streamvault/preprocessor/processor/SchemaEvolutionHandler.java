package com.bank.streamvault.preprocessor.processor;

import com.bank.streamvault.preprocessor.model.FieldSpec;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 *
 * Section 7.1 step [2] / Section 7.5 SCHEMA_EVOLUTION_UNKNOWN: any field
 * present in the deserialized source record's Avro schema that is NOT one of
 * the field names cached from CONFIG.PIPELINE_SCHEMA_CONFIG for this
 * pipeline is nulled and reported (never dropped from the record entirely —
 * nulling preserves the envelope-building step's ability to iterate a
 * consistent field set). Runs before validation so a not-yet-catalogued
 * field can never itself trigger a spurious METADATA_VALIDATION_FAILED.
 */
@Component
public class SchemaEvolutionHandler {

    /** Nulls unknown fields in place and returns their names. */
    public List<String> handle(GenericRecord record, List<FieldSpec> fieldSpecs) {
        Set<String> known = fieldSpecs.stream()
                .map(FieldSpec::getFieldName)
                .collect(Collectors.toUnmodifiableSet());

        List<String> unknown = new ArrayList<>();
        for (Schema.Field field : record.getSchema().getFields()) {
            if (known.contains(field.name())) {
                continue;
            }
            if (record.get(field.name()) != null) {
                unknown.add(field.name());
                record.put(field.name(), null);
            }
        }
        return unknown;
    }
}
