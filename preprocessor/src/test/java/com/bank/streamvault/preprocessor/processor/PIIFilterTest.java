package com.bank.streamvault.preprocessor.processor;

import com.bank.streamvault.preprocessor.model.FieldSpec;
import com.bank.streamvault.preprocessor.testutil.AvroTestSupport;
import org.apache.avro.generic.GenericData;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PIIFilterTest {

    private final PIIFilter piiFilter = new PIIFilter();

    @Test
    void nullsFieldsFlaggedPiiAndReportsWhichWereStripped() {
        List<FieldSpec> specs = List.of(
                AvroTestSupport.field("client_id", FieldSpec.DataType.STRING).nullable(false).pii(true).build(),
                AvroTestSupport.field("client_name", FieldSpec.DataType.STRING).nullable(true).pii(true).build()
        );
        GenericData.Record record = AvroTestSupport.record("CustodyPos", Map.of(
                "client_id", "C1", "client_name", "Jane Doe"), specs);

        List<String> stripped = piiFilter.strip(record, specs);

        assertThat(stripped).containsExactlyInAnyOrder("client_id", "client_name");
        assertThat(record.get("client_id")).isNull();
        assertThat(record.get("client_name")).isNull();
    }

    @Test
    void leavesNonPiiFieldsUntouchedAndSkipsAlreadyNullPiiFields() {
        List<FieldSpec> specs = List.of(
                AvroTestSupport.field("account_key", FieldSpec.DataType.STRING).nullable(false).pii(false).build(),
                AvroTestSupport.field("taxpayer_id", FieldSpec.DataType.STRING).nullable(true).pii(true).build()
        );
        GenericData.Record record = AvroTestSupport.record("Tax", Map.of("account_key", "ACC1"), specs);

        List<String> stripped = piiFilter.strip(record, specs);

        assertThat(stripped).isEmpty();
        assertThat(record.get("account_key")).isEqualTo("ACC1");
    }
}
