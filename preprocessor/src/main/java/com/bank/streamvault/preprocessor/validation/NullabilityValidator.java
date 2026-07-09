package com.bank.streamvault.preprocessor.validation;

import com.bank.streamvault.preprocessor.model.FieldSpec;
import com.bank.streamvault.preprocessor.model.RejectReason;
import org.apache.avro.generic.GenericRecord;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;

/**
 *
 * Section 7.1 step 3, first check: any field flagged is_nullable = FALSE in
 * CONFIG.PIPELINE_SCHEMA_CONFIG that is null (or absent — a field the source
 * record never carried at all) on the record fails with NULL_NON_NULLABLE.
 * Runs before MetadataValidator so a missing required value is never also
 * reported as a type/range/allow-list violation.
 */
@Component
public class NullabilityValidator implements FieldValidator {

    @Override
    public Optional<ValidationFailure> validate(GenericRecord record, List<FieldSpec> fieldSpecs) {
        for (FieldSpec spec : fieldSpecs) {
            if (spec.isNullable()) {
                continue;
            }
            boolean hasField = record.getSchema().getField(spec.getFieldName()) != null;
            Object value = hasField ? record.get(spec.getFieldName()) : null;
            if (value == null) {
                return Optional.of(new ValidationFailure(
                        RejectReason.NULL_NON_NULLABLE,
                        "Field '" + spec.getFieldName() + "' is null but is_nullable=false"));
            }
        }
        return Optional.empty();
    }
}
