package com.bank.streamvault.preprocessor.processor;

import com.bank.streamvault.preprocessor.model.FieldSpec;
import org.apache.avro.generic.GenericRecord;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 *
 * Section 1.1 hard constraint "PII never leaves the preprocessor" + Section
 * 7.5 PII_FIELD_PRESENT: nulls out every field flagged is_pii = TRUE in the
 * cached FieldSpec list, in place, regardless of which business area the
 * pipeline belongs to (client_name for custody positions, taxpayer_id for
 * tax, billing_contact_email for billing, ...). Never references a business
 * field name directly.
 *
 * Only fields that actually carried a non-null value are reported as
 * "stripped" — nothing to alert on if the source never populated the PII
 * field for this record.
 */
@Component
public class PIIFilter {

    /** Nulls PII fields in place and returns the names of the fields that actually held a value. */
    public List<String> strip(GenericRecord record, List<FieldSpec> fieldSpecs) {
        List<String> stripped = new ArrayList<>();
        for (FieldSpec spec : fieldSpecs) {
            if (!spec.isPii()) {
                continue;
            }
            if (record.getSchema().getField(spec.getFieldName()) == null) {
                continue;
            }
            if (record.get(spec.getFieldName()) != null) {
                stripped.add(spec.getFieldName());
                record.put(spec.getFieldName(), null);
            }
        }
        return stripped;
    }
}
