package com.bank.streamvault.preprocessor.model;

/**
 *
 * The 7 reject/alert codes of Section 7.5. Destination tells the topology
 * which sink a failure routes to:
 *  - REJECT_TOPIC: record is wrapped in a reject envelope and produced to
 *    the pipeline's reject topic
 *  - ALERT_ONLY: record still proceeds down the VALID path; only an alert is
 *    raised (PII_FIELD_PRESENT, SCHEMA_EVOLUTION_UNKNOWN)
 *  - DLQ_TOPIC: unparseable record, produced to the pipeline's DLQ topic
 */
public enum RejectReason {

    BRANCH_ID_INVALID("Branch not in allowed list", Destination.REJECT_TOPIC),
    COUNTRY_INVALID("Country not in allowed list", Destination.REJECT_TOPIC),
    NULL_NON_NULLABLE("Null in non-nullable field", Destination.REJECT_TOPIC),
    METADATA_VALIDATION_FAILED("Type/length/range/allowed-value violation", Destination.REJECT_TOPIC),
    PII_FIELD_PRESENT("PII field stripped before produce", Destination.ALERT_ONLY),
    SCHEMA_EVOLUTION_UNKNOWN("Unknown source field nulled", Destination.ALERT_ONLY),
    DESERIALIZE_FAIL("Corrupt Avro payload", Destination.DLQ_TOPIC);

    private final String meaning;
    private final Destination destination;

    RejectReason(String meaning, Destination destination) {
        this.meaning = meaning;
        this.destination = destination;
    }

    public String meaning() {
        return meaning;
    }

    public Destination destination() {
        return destination;
    }

    public enum Destination {
        REJECT_TOPIC, ALERT_ONLY, DLQ_TOPIC
    }
}
