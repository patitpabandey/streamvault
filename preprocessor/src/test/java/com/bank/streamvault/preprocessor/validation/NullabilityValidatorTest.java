package com.bank.streamvault.preprocessor.validation;

import com.bank.streamvault.preprocessor.model.FieldSpec;
import com.bank.streamvault.preprocessor.model.RejectReason;
import com.bank.streamvault.preprocessor.testutil.AvroTestSupport;
import org.apache.avro.generic.GenericData;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class NullabilityValidatorTest {

    private final NullabilityValidator validator = new NullabilityValidator();

    @Test
    void failsWhenNonNullableFieldIsNull() {
        List<FieldSpec> specs = List.of(
                AvroTestSupport.field("invoice_id", FieldSpec.DataType.STRING).nullable(false).build(),
                AvroTestSupport.field("fee_amount", FieldSpec.DataType.DOUBLE).nullable(false).build()
        );
        GenericData.Record record = AvroTestSupport.record("Billing", Map.of("invoice_id", "INV1"), specs); // fee_amount left null

        Optional<ValidationFailure> failure = validator.validate(record, specs);

        assertThat(failure).isPresent();
        assertThat(failure.get().code()).isEqualTo(RejectReason.NULL_NON_NULLABLE);
        assertThat(failure.get().reason()).contains("fee_amount");
    }

    @Test
    void passesWhenNullableFieldIsNull() {
        List<FieldSpec> specs = List.of(
                AvroTestSupport.field("invoice_id", FieldSpec.DataType.STRING).nullable(false).build(),
                AvroTestSupport.field("billing_contact_email", FieldSpec.DataType.STRING).nullable(true).build()
        );
        GenericData.Record record = AvroTestSupport.record("Billing", Map.of("invoice_id", "INV1"), specs);

        assertThat(validator.validate(record, specs)).isEmpty();
    }
}
