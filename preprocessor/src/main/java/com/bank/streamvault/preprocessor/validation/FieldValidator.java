package com.bank.streamvault.preprocessor.validation;

import com.bank.streamvault.preprocessor.model.FieldSpec;
import org.apache.avro.generic.GenericRecord;

import java.util.List;
import java.util.Optional;

/**
 *
 * Common contract for every validation branch in Section 7.1 step 3. Each
 * implementation operates ONLY on the GenericRecord + its cached FieldSpec
 * list — never on a named business field — so the exact same validator
 * instance serves every pipeline/business area.
 *
 * TopologyBuilder/MessageProcessor apply validators in Section 7.1's
 * first-match-wins order:
 *   NullabilityValidator -> MetadataValidator -> BranchValidator -> CountryValidator
 * and stop at the first Optional.isPresent() result.
 */
public interface FieldValidator {

    Optional<ValidationFailure> validate(GenericRecord record, List<FieldSpec> fieldSpecs);
}
