package com.bank.streamvault.preprocessor.config;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.cache.PipelineSchemaCache;
import com.bank.streamvault.preprocessor.model.FieldSpec;
import com.bank.streamvault.preprocessor.model.PipelineConfig;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 *
 * Reads CONFIG.PIPELINE_CONFIG and CONFIG.PIPELINE_SCHEMA_CONFIG (Snowflake,
 * via JDBC) at startup, filtered to this instance's GROUP_NAME (Section 7.3),
 * and on a fixed schedule thereafter. Populates {@link PipelineSchemaCache}
 * with the field-spec side; keeps its own snapshot of PipelineConfig rows
 * (by pipeline_id and by every topic name it owns) for TopologyBuilder,
 * TopicAuthorizationChecker and RetryProductionExceptionHandler to consult.
 *
 * Section 7.4 "Reference DB down": any refresh failure retains the previous
 * snapshot untouched and only alerts — this loader never throws out of
 * {@link #refresh()} and never blocks record processing.
 *
 * Section 7.4 "No schema specs for pipeline": a PIPELINE_CONFIG row with zero
 * matching PIPELINE_SCHEMA_CONFIG rows is loaded here (so its topic/name
 * metadata is available for alerting) but TopologyBuilder is expected to
 * check PipelineSchemaCache.hasSpecs(pipelineId) before wiring it, and skip
 * + alert instead of building a sub-topology with no field knowledge.
 *
 * STATIC BRIDGE NOTE: Kafka Streams instantiates ProductionExceptionHandler /
 * DeserializationExceptionHandler via a no-arg constructor through
 * StreamsConfig reflection — outside Spring's container. To let those
 * handlers resolve "which pipeline owns this topic" without re-implementing
 * JDBC access, this loader publishes its latest snapshot to a static field
 * that non-Spring-managed classes may read. This is the one deliberate
 * exception to constructor injection in this codebase.
 */
@Slf4j
@Component
public class PipelineConfigLoader {

    private static final String PIPELINE_CONFIG_SQL = """
            SELECT PIPELINE_ID, PIPELINE_NAME, BUSINESS_AREA, PIPELINE_GROUP,
                   SOURCE_TOPIC, VALID_TOPIC, REJECT_TOPIC, DLQ_TOPIC,
                   SOURCE_SCHEMA_SUBJECT, VALID_SCHEMA_SUBJECT, REJECT_SCHEMA_SUBJECT,
                   BUSINESS_KEY_COLUMN, SOURCE_PARTITION_COUNT,
                   BRONZE_TABLE, SILVER_TABLE, GOLD_TABLE, SECURED_VIEW_NAME, LISTING_NAME,
                   CLIENT_ACCOUNT_LOCATOR, REJECT_S3_PREFIX, CLIENT_TIER,
                   VOLUME_STDDEV_THRESHOLD, VOLUME_LOOKBACK_DAYS,
                   MAX_RETRY_ATTEMPTS, RETRY_BACKOFF_MS, PRODUCER_TIMEOUT_MS,
                   DATAZONE_ASSET_ID, DATA_CONTRACT_REF, SLA_SECONDS, ACTIVE
            FROM CONFIG.PIPELINE_CONFIG
            WHERE PIPELINE_GROUP = ? AND ACTIVE = TRUE
            """;

    private static final String SCHEMA_CONFIG_SQL = """
            SELECT PIPELINE_ID, FIELD_NAME, FIELD_ORDER, DATA_TYPE, IS_NULLABLE, IS_PII, IS_CDE,
                   IS_BUSINESS_KEY, MAX_LENGTH, MIN_VALUE, MAX_VALUE, ALLOWED_VALUES, CATALOG_VERSION
            FROM CONFIG.PIPELINE_SCHEMA_CONFIG
            WHERE PIPELINE_ID IN (%s) AND EFFECTIVE_TO IS NULL
            ORDER BY PIPELINE_ID, FIELD_ORDER
            """;

    /** Non-Spring-managed Kafka handlers read this. See class javadoc "STATIC BRIDGE NOTE". */
    private static volatile Map<String, PipelineConfig> STATIC_CONFIG_BY_TOPIC = Map.of();
    private static volatile AlertService STATIC_ALERT_SERVICE;

    private final JdbcTemplate jdbc;
    private final StreamVaultProperties properties;
    private final PipelineSchemaCache pipelineSchemaCache;
    private final AlertService alertService;

    private volatile Map<String, PipelineConfig> configsByPipelineId = Map.of();
    private volatile Map<String, PipelineConfig> configsByTopic = Map.of();

    public PipelineConfigLoader(JdbcTemplate jdbc,
                                 StreamVaultProperties properties,
                                 PipelineSchemaCache pipelineSchemaCache,
                                 AlertService alertService) {
        this.jdbc = jdbc;
        this.properties = properties;
        this.pipelineSchemaCache = pipelineSchemaCache;
        this.alertService = alertService;
        STATIC_ALERT_SERVICE = alertService;
    }

    @PostConstruct
    public void load() {
        refresh();
    }

    @Scheduled(fixedDelayString = "${streamvault.cache.refresh-seconds:300}000")
    public void refresh() {
        try {
            List<PipelineConfig> configs = jdbc.query(PIPELINE_CONFIG_SQL, PIPELINE_CONFIG_ROW_MAPPER, properties.getGroupName());

            Map<String, PipelineConfig> byId = new LinkedHashMap<>();
            Map<String, PipelineConfig> byTopic = new LinkedHashMap<>();
            for (PipelineConfig config : configs) {
                byId.put(config.getPipelineId(), config);
                byTopic.put(config.getSourceTopic(), config);
                byTopic.put(config.getValidTopic(), config);
                byTopic.put(config.getRejectTopic(), config);
                byTopic.put(config.getDlqTopic(), config);
            }
            this.configsByPipelineId = Map.copyOf(byId);
            this.configsByTopic = Map.copyOf(byTopic);
            STATIC_CONFIG_BY_TOPIC = this.configsByTopic;

            if (configs.isEmpty()) {
                log.warn("No active PIPELINE_CONFIG rows found for group '{}'", properties.getGroupName());
            }

            loadSchemaConfig(byId.keySet());
        } catch (Exception e) {
            log.error("PipelineConfigLoader refresh failed for group '{}': {}", properties.getGroupName(), e.getMessage(), e);
            alertService.raise("PipelineConfigLoader", "CONFIG.PIPELINE_CONFIG refresh failed: " + e.getMessage());
            pipelineSchemaCache.markRefreshFailed(e.getMessage());
        }
    }

    private void loadSchemaConfig(Set<String> pipelineIds) {
        if (pipelineIds.isEmpty()) {
            return;
        }
        try {
            String placeholders = pipelineIds.stream().map(id -> "?").collect(Collectors.joining(","));
            String sql = String.format(SCHEMA_CONFIG_SQL, placeholders);
            List<Object> args = new ArrayList<>(pipelineIds);

            List<PipelineFieldRow> rows = jdbc.query(sql, SCHEMA_ROW_MAPPER, args.toArray());

            Map<String, List<FieldSpec>> byPipeline = new LinkedHashMap<>();
            for (PipelineFieldRow row : rows) {
                byPipeline.computeIfAbsent(row.pipelineId(), k -> new ArrayList<>()).add(row.fieldSpec());
            }
            pipelineSchemaCache.replaceAll(byPipeline);

            for (String pipelineId : pipelineIds) {
                if (!byPipeline.containsKey(pipelineId)) {
                    log.error("Pipeline '{}' is active in PIPELINE_CONFIG but has no PIPELINE_SCHEMA_CONFIG rows — that pipeline will be halted (others unaffected)", pipelineId);
                    alertService.raise(pipelineId, "No CONFIG.PIPELINE_SCHEMA_CONFIG rows found — pipeline halted, others unaffected");
                }
            }
        } catch (Exception e) {
            log.error("PIPELINE_SCHEMA_CONFIG refresh failed: {}", e.getMessage(), e);
            alertService.raise("PipelineConfigLoader", "CONFIG.PIPELINE_SCHEMA_CONFIG refresh failed: " + e.getMessage());
            pipelineSchemaCache.markRefreshFailed(e.getMessage());
        }
    }

    public List<PipelineConfig> activePipelines() {
        return List.copyOf(configsByPipelineId.values());
    }

    public PipelineConfig byPipelineId(String pipelineId) {
        return configsByPipelineId.get(pipelineId);
    }

    public PipelineConfig byTopic(String topic) {
        return configsByTopic.get(topic);
    }

    /** Used by the static-bridge Kafka handlers (RetryProductionExceptionHandler). */
    public static PipelineConfig resolveByTopicStatic(String topic) {
        return STATIC_CONFIG_BY_TOPIC.get(topic);
    }

    public static AlertService alertServiceStatic() {
        return STATIC_ALERT_SERVICE;
    }

    /**
     * Test-only hook: lets retry/*Test classes drive the static bridge
     * (RetryProductionExceptionHandler / DlqDeserializationExceptionHandler)
     * without standing up a full Spring context and a real JDBC datasource.
     * Never called from production code.
     */
    public static void setStaticStateForTesting(Map<String, PipelineConfig> configByTopic, AlertService alertService) {
        STATIC_CONFIG_BY_TOPIC = configByTopic;
        STATIC_ALERT_SERVICE = alertService;
    }

    private static final RowMapper<PipelineConfig> PIPELINE_CONFIG_ROW_MAPPER = (ResultSet rs, int rowNum) -> PipelineConfig.builder()
            .pipelineId(rs.getString("PIPELINE_ID"))
            .pipelineName(rs.getString("PIPELINE_NAME"))
            .businessArea(rs.getString("BUSINESS_AREA"))
            .pipelineGroup(rs.getString("PIPELINE_GROUP"))
            .sourceTopic(rs.getString("SOURCE_TOPIC"))
            .validTopic(rs.getString("VALID_TOPIC"))
            .rejectTopic(rs.getString("REJECT_TOPIC"))
            .dlqTopic(rs.getString("DLQ_TOPIC"))
            .sourceSchemaSubject(rs.getString("SOURCE_SCHEMA_SUBJECT"))
            .validSchemaSubject(rs.getString("VALID_SCHEMA_SUBJECT"))
            .rejectSchemaSubject(rs.getString("REJECT_SCHEMA_SUBJECT"))
            .businessKeyColumn(rs.getString("BUSINESS_KEY_COLUMN"))
            .sourcePartitionCount(rs.getInt("SOURCE_PARTITION_COUNT"))
            .bronzeTable(rs.getString("BRONZE_TABLE"))
            .silverTable(rs.getString("SILVER_TABLE"))
            .goldTable(rs.getString("GOLD_TABLE"))
            .securedViewName(rs.getString("SECURED_VIEW_NAME"))
            .listingName(rs.getString("LISTING_NAME"))
            .clientAccountLocator(rs.getString("CLIENT_ACCOUNT_LOCATOR"))
            .rejectS3Prefix(rs.getString("REJECT_S3_PREFIX"))
            .clientTier(rs.getString("CLIENT_TIER"))
            .volumeStddevThreshold(rs.getDouble("VOLUME_STDDEV_THRESHOLD"))
            .volumeLookbackDays(rs.getInt("VOLUME_LOOKBACK_DAYS"))
            .maxRetryAttempts(rs.getInt("MAX_RETRY_ATTEMPTS"))
            .retryBackoffMs(rs.getLong("RETRY_BACKOFF_MS"))
            .producerTimeoutMs(rs.getLong("PRODUCER_TIMEOUT_MS"))
            .datazoneAssetId(rs.getString("DATAZONE_ASSET_ID"))
            .dataContractRef(rs.getString("DATA_CONTRACT_REF"))
            .slaSeconds(rs.getInt("SLA_SECONDS"))
            .active(rs.getBoolean("ACTIVE"))
            .build();

    private record PipelineFieldRow(String pipelineId, FieldSpec fieldSpec) {
    }

    private static final RowMapper<PipelineFieldRow> SCHEMA_ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        String allowedValuesRaw = rs.getString("ALLOWED_VALUES");
        Set<String> allowedValues = (allowedValuesRaw == null || allowedValuesRaw.isBlank())
                ? Set.of()
                : Arrays.stream(allowedValuesRaw.split(","))
                        .map(String::trim)
                        .filter(s -> !s.isEmpty())
                        .collect(Collectors.toUnmodifiableSet());

        FieldSpec spec = FieldSpec.builder()
                .fieldName(rs.getString("FIELD_NAME"))
                .fieldOrder(rs.getInt("FIELD_ORDER"))
                .dataType(FieldSpec.DataType.fromConfigValue(rs.getString("DATA_TYPE")))
                .nullable(rs.getBoolean("IS_NULLABLE"))
                .pii(rs.getBoolean("IS_PII"))
                .cde(rs.getBoolean("IS_CDE"))
                .businessKey(rs.getBoolean("IS_BUSINESS_KEY"))
                .maxLength(nullableLong(rs, "MAX_LENGTH"))
                .minValue(nullableDouble(rs, "MIN_VALUE"))
                .maxValue(nullableDouble(rs, "MAX_VALUE"))
                .allowedValues(allowedValues)
                .catalogVersion(rs.getString("CATALOG_VERSION"))
                .build();
        return new PipelineFieldRow(rs.getString("PIPELINE_ID"), spec);
    };

    private static Long nullableLong(ResultSet rs, String column) throws SQLException {
        BigDecimal value = rs.getBigDecimal(column);
        return value == null ? null : value.longValue();
    }

    private static Double nullableDouble(ResultSet rs, String column) throws SQLException {
        BigDecimal value = rs.getBigDecimal(column);
        return value == null ? null : value.doubleValue();
    }
}
