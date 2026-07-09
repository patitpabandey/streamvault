package com.bank.streamvault.preprocessor.validation;

import com.bank.streamvault.preprocessor.cache.AllowedValuesCache;
import com.bank.streamvault.preprocessor.model.FieldSpec;
import com.bank.streamvault.preprocessor.model.RejectReason;
import com.bank.streamvault.preprocessor.testutil.AvroTestSupport;
import org.apache.avro.generic.GenericData;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class MetadataValidatorTest {

    private final MetadataValidator validator = new MetadataValidator(new AllowedValuesCache());

    @Test
    void failsOnMaxLengthViolation() {
        List<FieldSpec> specs = List.of(
                AvroTestSupport.field("tax_jurisdiction", FieldSpec.DataType.STRING).nullable(false).maxLength(2L).build()
        );
        GenericData.Record record = AvroTestSupport.record("Tax", Map.of("tax_jurisdiction", "TOO_LONG"), specs);

        Optional<ValidationFailure> failure = validator.validate(record, specs);

        assertThat(failure).isPresent();
        assertThat(failure.get().code()).isEqualTo(RejectReason.METADATA_VALIDATION_FAILED);
    }

    @Test
    void failsOnRangeViolation() {
        List<FieldSpec> specs = List.of(
                AvroTestSupport.field("withholding_rate", FieldSpec.DataType.DOUBLE).nullable(false).minValue(0d).maxValue(100d).build()
        );
        GenericData.Record record = AvroTestSupport.record("Tax", Map.of("withholding_rate", 150.0), specs);

        Optional<ValidationFailure> failure = validator.validate(record, specs);

        assertThat(failure).isPresent();
        assertThat(failure.get().code()).isEqualTo(RejectReason.METADATA_VALIDATION_FAILED);
        assertThat(failure.get().reason()).contains("withholding_rate");
    }

    @Test
    void failsOnAllowedValuesViolationForAGenericNonBranchNonCountryField() {
        List<FieldSpec> specs = List.of(
                AvroTestSupport.field("fee_type", FieldSpec.DataType.STRING).nullable(false)
                        .allowedValues(Set.of("CUSTODY_FEE", "TRANSACTION_FEE", "FX_FEE", "ADMIN_FEE")).build()
        );
        GenericData.Record record = AvroTestSupport.record("Billing", Map.of("fee_type", "BOGUS_FEE"), specs);

        Optional<ValidationFailure> failure = validator.validate(record, specs);

        assertThat(failure).isPresent();
        assertThat(failure.get().code()).isEqualTo(RejectReason.METADATA_VALIDATION_FAILED);
    }

    @Test
    void skipsAllowedValuesCheckForBranchAndCountryFieldsLeavingItToTheirDedicatedValidators() {
        List<FieldSpec> specs = List.of(
                AvroTestSupport.field(BranchValidator.FIELD_NAME, FieldSpec.DataType.STRING).nullable(false)
                        .allowedValues(Set.of("LON", "NYC")).build()
        );
        GenericData.Record record = AvroTestSupport.record("Custody", Map.of(BranchValidator.FIELD_NAME, "NOT_A_BRANCH"), specs);

        assertThat(validator.validate(record, specs)).isEmpty();
    }

    @Test
    void passesWhenEveryConstraintIsSatisfied() {
        List<FieldSpec> specs = List.of(
                AvroTestSupport.field("currency", FieldSpec.DataType.STRING).nullable(false).maxLength(10L)
                        .allowedValues(Set.of("USD", "EUR")).build()
        );
        GenericData.Record record = AvroTestSupport.record("Custody", Map.of("currency", "USD"), specs);

        assertThat(validator.validate(record, specs)).isEmpty();
    }
}
