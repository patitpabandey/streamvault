package com.bank.streamvault.preprocessor.testutil;

import com.bank.streamvault.preprocessor.model.FieldSpec;
import org.apache.avro.JsonProperties;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 *
 * Test-only helper mirroring processor.MessageProcessor's schema-construction
 * approach (plain Schema/Schema.Field, no SchemaBuilder fluent DSL) so unit
 * tests can build a GenericRecord for an arbitrary, ad-hoc field set without
 * depending on any per-business-area compiled class — proving the same
 * genericity the production code relies on.
 */
public final class AvroTestSupport {

    private AvroTestSupport() {
    }

    public static GenericData.Record record(String name, Map<String, Object> values, List<FieldSpec> fieldSpecs) {
        Schema schema = schemaFor(name, fieldSpecs);
        GenericData.Record record = new GenericData.Record(schema);
        values.forEach(record::put);
        return record;
    }

    public static Schema schemaFor(String name, List<FieldSpec> fieldSpecs) {
        List<Schema.Field> fields = new ArrayList<>();
        for (FieldSpec spec : fieldSpecs) {
            fields.add(avroField(spec.getFieldName(), avroPrimitive(spec.getDataType()), spec.isNullable()));
        }
        Schema schema = Schema.createRecord(name, null, "com.bank.streamvault.avro.test", false);
        schema.setFields(fields);
        return schema;
    }

    private static Schema avroPrimitive(FieldSpec.DataType dataType) {
        Schema.Type type = switch (dataType) {
            case STRING -> Schema.Type.STRING;
            case INT, DATE -> Schema.Type.INT;
            case LONG, TIMESTAMP -> Schema.Type.LONG;
            case DOUBLE -> Schema.Type.DOUBLE;
            case BOOLEAN -> Schema.Type.BOOLEAN;
        };
        return Schema.create(type);
    }

    private static Schema.Field avroField(String name, Schema baseType, boolean nullable) {
        if (nullable) {
            Schema union = Schema.createUnion(Schema.create(Schema.Type.NULL), baseType);
            return new Schema.Field(name, union, null, JsonProperties.NULL_VALUE);
        }
        return new Schema.Field(name, baseType, null);
    }

    public static FieldSpec.FieldSpecBuilder field(String name, FieldSpec.DataType type) {
        return FieldSpec.builder()
                .fieldName(name)
                .fieldOrder(0)
                .dataType(type)
                .nullable(true)
                .pii(false)
                .cde(false)
                .businessKey(false)
                .allowedValues(Set.of());
    }

    public static Map<String, Object> values() {
        return new LinkedHashMap<>();
    }
}
