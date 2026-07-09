package com.bank.streamvault.preprocessor.validation;

import com.bank.streamvault.preprocessor.cache.AllowedValuesCache;
import com.bank.streamvault.preprocessor.model.FieldSpec;
import com.bank.streamvault.preprocessor.model.RejectReason;
import org.apache.avro.generic.GenericRecord;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;

/**
 *
 * Section 7.1 step 3 / Section 7.5 COUNTRY_INVALID: same pattern as
 * {@link BranchValidator} — a thin named wrapper around the generic
 * allow-list engine, keyed to whichever cached field is named "country_code".
 * A pipeline with no country_code field (BILLING, TAX) is a silent no-op.
 */
@Component
public class CountryValidator implements FieldValidator {

    public static final String FIELD_NAME = "country_code";

    private final AllowedValuesCache allowedValuesCache;

    public CountryValidator(AllowedValuesCache allowedValuesCache) {
        this.allowedValuesCache = allowedValuesCache;
    }

    @Override
    public Optional<ValidationFailure> validate(GenericRecord record, List<FieldSpec> fieldSpecs) {
        Optional<FieldSpec> countrySpec = fieldSpecs.stream()
                .filter(spec -> FIELD_NAME.equals(spec.getFieldName()))
                .findFirst();
        if (countrySpec.isEmpty()) {
            return Optional.empty();
        }
        FieldSpec spec = countrySpec.get();
        if (!spec.hasAllowedValues()) {
            return Optional.empty();
        }
        Object value = record.getSchema().getField(FIELD_NAME) != null ? record.get(FIELD_NAME) : null;
        if (!allowedValuesCache.isAllowed(spec, value)) {
            return Optional.of(new ValidationFailure(
                    RejectReason.COUNTRY_INVALID,
                    "country_code '" + value + "' not in allowed list " + spec.getAllowedValues()));
        }
        return Optional.empty();
    }
}
