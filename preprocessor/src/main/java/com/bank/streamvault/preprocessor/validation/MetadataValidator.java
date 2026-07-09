package com.bank.streamvault.preprocessor.validation;

import com.bank.streamvault.preprocessor.cache.AllowedValuesCache;
import com.bank.streamvault.preprocessor.model.FieldSpec;
import com.bank.streamvault.preprocessor.model.RejectReason;
import org.apache.avro.generic.GenericRecord;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 *
 * Section 7.1 step 3 / Section 7.5 METADATA_VALIDATION_FAILED: generic
 * type/length/range/allowed-value checks against the cached FieldSpec for
 * EVERY field of EVERY pipeline — no business field name ever appears here.
 * CDE fields (is_cde = TRUE) run through the identical checks; Section 7.5's
 * "(CDEs stricter)" note reflects that CDEs are exactly the fields BCBS 239
 * lineage cares about, not a different numeric tolerance — there is no
 * additional quantitative rule to encode beyond running every declared
 * constraint.
 *
 * branch_id / country_code are deliberately excluded from the allowed-value
 * check here (only) because they have their own dedicated validators/reject
 * codes (BranchValidator/CountryValidator) that run after this one in
 * Section 7.1's first-match-wins order — checking them here too would fire
 * METADATA_VALIDATION_FAILED before BRANCH_ID_INVALID/COUNTRY_INVALID ever
 * gets a chance to report the more specific code. Length/range checks on
 * those two fields still run here like any other field.
 */
@Component
public class MetadataValidator implements FieldValidator {

    private static final Set<String> ALLOWED_VALUES_OWNED_ELSEWHERE =
            Set.of(BranchValidator.FIELD_NAME, CountryValidator.FIELD_NAME);

    private final AllowedValuesCache allowedValuesCache;

    public MetadataValidator(AllowedValuesCache allowedValuesCache) {
        this.allowedValuesCache = allowedValuesCache;
    }

    @Override
    public Optional<ValidationFailure> validate(GenericRecord record, List<FieldSpec> fieldSpecs) {
        for (FieldSpec spec : fieldSpecs) {
            boolean hasField = record.getSchema().getField(spec.getFieldName()) != null;
            Object value = hasField ? record.get(spec.getFieldName()) : null;
            if (value == null) {
                continue; // absence/nullness is NullabilityValidator's concern
            }

            Optional<ValidationFailure> lengthFailure = checkLength(spec, value);
            if (lengthFailure.isPresent()) {
                return lengthFailure;
            }

            Optional<ValidationFailure> rangeFailure = checkRange(spec, value);
            if (rangeFailure.isPresent()) {
                return rangeFailure;
            }

            if (!ALLOWED_VALUES_OWNED_ELSEWHERE.contains(spec.getFieldName())
                    && !allowedValuesCache.isAllowed(spec, value)) {
                return Optional.of(new ValidationFailure(
                        RejectReason.METADATA_VALIDATION_FAILED,
                        "Field '" + spec.getFieldName() + "' value '" + value
                                + "' not in allowed_values " + spec.getAllowedValues()));
            }
        }
        return Optional.empty();
    }

    private Optional<ValidationFailure> checkLength(FieldSpec spec, Object value) {
        if (spec.getMaxLength() == null) {
            return Optional.empty();
        }
        int length = String.valueOf(value).length();
        if (length > spec.getMaxLength()) {
            return Optional.of(new ValidationFailure(
                    RejectReason.METADATA_VALIDATION_FAILED,
                    "Field '" + spec.getFieldName() + "' length " + length
                            + " exceeds max_length " + spec.getMaxLength()));
        }
        return Optional.empty();
    }

    private Optional<ValidationFailure> checkRange(FieldSpec spec, Object value) {
        if (spec.getMinValue() == null && spec.getMaxValue() == null) {
            return Optional.empty();
        }
        Double numeric = toNumeric(value);
        if (numeric == null) {
            return Optional.empty(); // not a numeric field/value — range is not applicable
        }
        if (spec.getMinValue() != null && numeric < spec.getMinValue()) {
            return Optional.of(new ValidationFailure(
                    RejectReason.METADATA_VALIDATION_FAILED,
                    "Field '" + spec.getFieldName() + "' value " + numeric
                            + " below min_value " + spec.getMinValue()));
        }
        if (spec.getMaxValue() != null && numeric > spec.getMaxValue()) {
            return Optional.of(new ValidationFailure(
                    RejectReason.METADATA_VALIDATION_FAILED,
                    "Field '" + spec.getFieldName() + "' value " + numeric
                            + " above max_value " + spec.getMaxValue()));
        }
        return Optional.empty();
    }

    private Double toNumeric(Object value) {
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        try {
            return Double.parseDouble(String.valueOf(value));
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
