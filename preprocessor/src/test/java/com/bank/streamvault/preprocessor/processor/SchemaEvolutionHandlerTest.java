package com.bank.streamvault.preprocessor.processor;

import com.bank.streamvault.preprocessor.model.FieldSpec;
import org.apache.avro.JsonProperties;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class SchemaEvolutionHandlerTest {

    private final SchemaEvolutionHandler handler = new SchemaEvolutionHandler();

    @Test
    void nullsAndReportsFieldsNotInCachedSpec() {
        // Source record schema carries a field ("new_regulatory_flag") that
        // CONFIG.PIPELINE_SCHEMA_CONFIG does not yet know about — simulates
        // an upstream schema evolution ahead of the nightly DataZone sync.
        Schema schema = Schema.createRecord("Evolved", null, "test", false);
        schema.setFields(List.of(
                new Schema.Field("account_key", Schema.create(Schema.Type.STRING), null),
                new Schema.Field("new_regulatory_flag",
                        Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING)),
                        null, JsonProperties.NULL_VALUE)
        ));
        GenericData.Record record = new GenericData.Record(schema);
        record.put("account_key", "ACC1");
        record.put("new_regulatory_flag", "Y");

        List<FieldSpec> knownSpecs = List.of(
                FieldSpec.builder().fieldName("account_key").fieldOrder(1)
                        .dataType(FieldSpec.DataType.STRING).nullable(false)
                        .allowedValues(java.util.Set.of()).build()
        );

        List<String> unknown = handler.handle(record, knownSpecs);

        assertThat(unknown).containsExactly("new_regulatory_flag");
        assertThat(record.get("new_regulatory_flag")).isNull();
        assertThat(record.get("account_key")).isEqualTo("ACC1");
    }

    @Test
    void noOpWhenEverySourceFieldIsKnown() {
        Schema schema = Schema.createRecord("Known", null, "test", false);
        schema.setFields(List.of(new Schema.Field("invoice_id", Schema.create(Schema.Type.STRING), null)));
        GenericData.Record record = new GenericData.Record(schema);
        record.put("invoice_id", "INV1");

        List<FieldSpec> knownSpecs = List.of(
                FieldSpec.builder().fieldName("invoice_id").fieldOrder(1)
                        .dataType(FieldSpec.DataType.STRING).nullable(false)
                        .allowedValues(java.util.Set.of()).build()
        );

        assertThat(handler.handle(record, knownSpecs)).isEmpty();
        assertThat(record.get("invoice_id")).isEqualTo("INV1");
    }
}
