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
 * Section 7.1 step 3 / Section 7.5 BRANCH_ID_INVALID: a thin named wrapper
 * around the generic "check field X against its allowed_values list if the
 * field spec defines one" engine (AllowedValuesCache.isAllowed). Kept as its
 * own class (rather than folded into MetadataValidator) purely because the
 * repo tree in Section 2 names it explicitly and because it must carry its
 * own distinct reject code.
 *
 * Not every pipeline has a branch concept (BILLING, TAX do not — see seed
 * data) — this validator is a deliberate no-op when the designated field is
 * absent from the pipeline's cached field specs, or when that field defines
 * no allow-list.
 */
@Component
public class BranchValidator implements FieldValidator {

    /** Convention: the branch field is whichever cached field is literally named this. */
    public static final String FIELD_NAME = "branch_id";

    private final AllowedValuesCache allowedValuesCache;

    public BranchValidator(AllowedValuesCache allowedValuesCache) {
        this.allowedValuesCache = allowedValuesCache;
    }

    @Override
    public Optional<ValidationFailure> validate(GenericRecord record, List<FieldSpec> fieldSpecs) {
        Optional<FieldSpec> branchSpec = fieldSpecs.stream()
                .filter(spec -> FIELD_NAME.equals(spec.getFieldName()))
                .findFirst();
        if (branchSpec.isEmpty()) {
            return Optional.empty();
        }
        FieldSpec spec = branchSpec.get();
        if (!spec.hasAllowedValues()) {
            return Optional.empty();
        }
        Object value = record.getSchema().getField(FIELD_NAME) != null ? record.get(FIELD_NAME) : null;
        if (!allowedValuesCache.isAllowed(spec, value)) {
            return Optional.of(new ValidationFailure(
                    RejectReason.BRANCH_ID_INVALID,
                    "branch_id '" + value + "' not in allowed list " + spec.getAllowedValues()));
        }
        return Optional.empty();
    }
}
