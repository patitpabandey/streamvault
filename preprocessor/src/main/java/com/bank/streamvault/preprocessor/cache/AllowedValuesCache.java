package com.bank.streamvault.preprocessor.cache;

/*
 *
 * NOTE ON REDESIGN: this file previously queried a static `ref` schema
 * (ref.allowed_branch_ids / ref.allowed_country_codes) — that hardcodes two
 * business-specific fields and does not generalize to pipelines that carry
 * no branch/country concept at all (BILLING, TAX — see seed data). The
 * authoritative source of an allow-list is now CONFIG.PIPELINE_SCHEMA_CONFIG.
 * ALLOWED_VALUES for whichever field the caller names, already cached as
 * FieldSpec.allowedValues by PipelineSchemaCache. This class's only remaining
 * job is to avoid re-splitting the same CSV string on every record.
 */

import com.bank.streamvault.preprocessor.model.FieldSpec;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Parses and memoizes CONFIG.PIPELINE_SCHEMA_CONFIG.ALLOWED_VALUES (a
 * comma-separated string) into a {@code Set<String>} keyed by the raw string
 * itself (identical allow-lists across pipelines/fields share one parse).
 * Used generically by every validator that needs an allow-list check
 * (validation.BranchValidator, validation.CountryValidator, and
 * validation.MetadataValidator for any other field that defines one) — none
 * of them know or care which business field they're checking.
 */
@Component
public class AllowedValuesCache {

    private final Map<String, Set<String>> parsed = new ConcurrentHashMap<>();

    /** Parses (and caches) FieldSpec.allowedValues is already a Set from PipelineSchemaCache load time;
     *  this method exists for the raw-CSV path (e.g. a validator handed a raw string directly). */
    public Set<String> parse(String csv) {
        if (csv == null || csv.isBlank()) {
            return Set.of();
        }
        return parsed.computeIfAbsent(csv, key -> Arrays.stream(key.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toUnmodifiableSet()));
    }

    /**
     * Generic allow-list check: passes if the field defines no allow-list at
     * all (unrestricted), if the value is null (nullability is a separate
     * concern owned by NullabilityValidator), or if the value is a member.
     */
    public boolean isAllowed(FieldSpec fieldSpec, Object value) {
        if (fieldSpec == null || !fieldSpec.hasAllowedValues() || value == null) {
            return true;
        }
        return fieldSpec.getAllowedValues().contains(String.valueOf(value));
    }
}
