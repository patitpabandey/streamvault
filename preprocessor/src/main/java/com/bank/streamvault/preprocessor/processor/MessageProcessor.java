package com.bank.streamvault.preprocessor.processor;

import com.bank.streamvault.preprocessor.model.FieldSpec;
import com.bank.streamvault.preprocessor.model.PipelineConfig;
import com.bank.streamvault.preprocessor.model.RejectReason;
import org.apache.avro.JsonProperties;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 *
 * Builds the valid/reject envelope records of Section 6.2/6.3, generically,
 * over whatever business fields a pipeline's cached FieldSpec list describes
 * — this class never assumes a field like account_key or position_qty
 * exists. It works for a custody-position-shaped record and a billing- or
 * tax-shaped record identically.
 *
 * SCHEMA NOTE (resolved ambiguity): rather than round-tripping to Schema
 * Registry to fetch the already-registered valid/reject schema for every
 * record, the valid/reject Avro Schema is constructed in memory directly
 * from the same FieldSpec list that (in the separate, out-of-scope
 * schema-registry/ generator) also drives the registered .avsc — business
 * fields keep FieldSpec.dataType/nullable, envelope + reject fields are
 * fixed per Section 6.2/6.3. is_nullable=true fields become ["null", type]
 * unions with a null default (matching the PII-nullable-union rule of
 * Section 6), matching exactly what BACKWARD_TRANSITIVE compatibility
 * expects. The actual wire-level registration/compatibility check still
 * happens inside KafkaAvroSerializer against Schema Registry at produce
 * time (see serialization.AvroSerdes) — this class only needs to hand it a
 * structurally-correct GenericRecord. Built with the plain Schema/Schema.Field
 * API (not the SchemaBuilder fluent DSL) so the shape is unambiguous and
 * trivially testable.
 */
@Component
public class MessageProcessor {

    private static final String NAMESPACE = "com.bank.streamvault.avro";

    private static final Set<String> ENVELOPE_AND_REJECT_FIELDS = Set.of(
            "pipeline_id", "source_batch_id", "source_partition", "source_offset",
            "processing_ts", "reject_code", "reject_reason");

    private final Map<String, Schema> validSchemaCache = new ConcurrentHashMap<>();
    private final Map<String, Schema> rejectSchemaCache = new ConcurrentHashMap<>();

    public GenericRecord buildValidRecord(GenericRecord source,
                                           PipelineConfig pipelineConfig,
                                           List<FieldSpec> fieldSpecs,
                                           String sourceBatchId,
                                           int sourcePartition,
                                           long sourceOffset,
                                           long processingTs) {
        Schema schema = validSchemaCache.computeIfAbsent(
                cacheKey(pipelineConfig.getPipelineId(), fieldSpecs),
                k -> buildSchema(pipelineConfig.getPipelineId() + "Valid", fieldSpecs, false));

        GenericData.Record envelope = new GenericData.Record(schema);
        copyBusinessFields(source, schema, envelope);
        envelope.put("pipeline_id", pipelineConfig.getPipelineId());
        envelope.put("source_batch_id", sourceBatchId);
        envelope.put("source_partition", sourcePartition);
        envelope.put("source_offset", sourceOffset);
        envelope.put("processing_ts", processingTs);
        return envelope;
    }

    public GenericRecord buildRejectRecord(GenericRecord source,
                                            PipelineConfig pipelineConfig,
                                            List<FieldSpec> fieldSpecs,
                                            String sourceBatchId,
                                            int sourcePartition,
                                            long sourceOffset,
                                            long processingTs,
                                            RejectReason rejectReason,
                                            String reason) {
        Schema schema = rejectSchemaCache.computeIfAbsent(
                cacheKey(pipelineConfig.getPipelineId(), fieldSpecs),
                k -> buildSchema(pipelineConfig.getPipelineId() + "Reject", fieldSpecs, true));

        GenericData.Record envelope = new GenericData.Record(schema);
        copyBusinessFields(source, schema, envelope);
        envelope.put("pipeline_id", pipelineConfig.getPipelineId());
        envelope.put("source_batch_id", sourceBatchId);
        envelope.put("source_partition", sourcePartition);
        envelope.put("source_offset", sourceOffset);
        envelope.put("processing_ts", processingTs);
        envelope.put("reject_code", rejectReason.name());
        envelope.put("reject_reason", reason);
        return envelope;
    }

    private void copyBusinessFields(GenericRecord source, Schema targetSchema, GenericData.Record target) {
        for (Schema.Field field : targetSchema.getFields()) {
            if (ENVELOPE_AND_REJECT_FIELDS.contains(field.name())) {
                continue;
            }
            Object value = source.getSchema().getField(field.name()) != null
                    ? source.get(field.name())
                    : null;
            target.put(field.name(), value);
        }
    }

    private String cacheKey(String pipelineId, List<FieldSpec> fieldSpecs) {
        return pipelineId + "#" + fieldSpecs.hashCode();
    }

    /**
     * NOTE: Section 6.1's own source record already carries a business field
     * literally named "source_batch_id" (field_order=1 for every seed
     * pipeline) and Section 6.2 also lists source_batch_id among the
     * envelope fields to add — that is documenting the same logical field,
     * not asking for two Avro fields of the same name (which Avro schemas
     * disallow outright). {@code addedNames} makes the envelope/reject
     * fields idempotent against whatever business fields already claimed
     * that name; the envelope value (passed in by the caller, itself read
     * from the source record) is always the one written via
     * GenericData.Record#put(...) regardless of which loop declared the
     * Schema.Field.
     */
    private Schema buildSchema(String recordName, List<FieldSpec> fieldSpecs, boolean withRejectFields) {
        List<Schema.Field> avroFields = new ArrayList<>();
        Set<String> addedNames = new java.util.LinkedHashSet<>();

        for (FieldSpec spec : fieldSpecs) {
            if (addedNames.add(spec.getFieldName())) {
                avroFields.add(toAvroField(spec.getFieldName(), avroPrimitive(spec.getDataType()), spec.isNullable()));
            }
        }

        addEnvelopeField(avroFields, addedNames, "pipeline_id", Schema.Type.STRING);
        addEnvelopeField(avroFields, addedNames, "source_batch_id", Schema.Type.STRING);
        addEnvelopeField(avroFields, addedNames, "source_partition", Schema.Type.INT);
        addEnvelopeField(avroFields, addedNames, "source_offset", Schema.Type.LONG);
        addEnvelopeField(avroFields, addedNames, "processing_ts", Schema.Type.LONG);

        if (withRejectFields) {
            addEnvelopeField(avroFields, addedNames, "reject_code", Schema.Type.STRING);
            addEnvelopeField(avroFields, addedNames, "reject_reason", Schema.Type.STRING);
        }

        Schema schema = Schema.createRecord(recordName, null, NAMESPACE, false);
        schema.setFields(avroFields);
        return schema;
    }

    private void addEnvelopeField(List<Schema.Field> avroFields, Set<String> addedNames, String name, Schema.Type type) {
        if (addedNames.add(name)) {
            avroFields.add(toAvroField(name, Schema.create(type), false));
        }
    }

    /** DATE/TIMESTAMP travel over the wire as epoch-day / epoch-millis (int/long); the logical-type
     *  annotation belongs to the separate, out-of-scope schema-registry/ generator's .avsc, not this
     *  in-memory GenericRecord shape. */
    private Schema avroPrimitive(FieldSpec.DataType dataType) {
        Schema.Type avroType = switch (dataType) {
            case STRING -> Schema.Type.STRING;
            case INT, DATE -> Schema.Type.INT;
            case LONG, TIMESTAMP -> Schema.Type.LONG;
            case DOUBLE -> Schema.Type.DOUBLE;
            case BOOLEAN -> Schema.Type.BOOLEAN;
        };
        return Schema.create(avroType);
    }

    private Schema.Field toAvroField(String name, Schema baseType, boolean nullable) {
        if (nullable) {
            Schema unionSchema = Schema.createUnion(Schema.create(Schema.Type.NULL), baseType);
            return new Schema.Field(name, unionSchema, null, JsonProperties.NULL_VALUE);
        }
        return new Schema.Field(name, baseType, null);
    }
}
