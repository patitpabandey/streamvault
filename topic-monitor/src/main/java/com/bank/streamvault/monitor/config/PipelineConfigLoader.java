package com.bank.streamvault.monitor.config;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Loads the subset of CONFIG.PIPELINE_CONFIG relevant to this Topic Monitor
 * instance's scope (platinum, or standard = standard-a + standard-b — see
 * README annotations in Section 11 / the task brief: the doc names only two
 * monitor consumer groups even though pipeline_group has three values,
 * because header-counting is generic across whichever Preprocessor
 * deployment produced the records).
 *
 * Mirrors the Preprocessor's own startup-time, group-filtered config load
 * (Section 7.3: "Each instance reads pipeline_config at startup filtered to
 * its group"). Like the Preprocessor, adding a pipeline or moving one
 * between groups requires a rolling restart of the affected monitor
 * deployment(s) to pick up the new topic list — the Kafka consumer group
 * subscription here is computed once at startup, not re-subscribed live.
 */
@Slf4j
@Component
public class PipelineConfigLoader {

    private static final String PLATINUM_GROUP = "platinum";
    private static final Set<String> STANDARD_GROUPS = Set.of("standard-a", "standard-b");

    private final JdbcTemplate jdbc;
    private final MonitorProperties properties;

    private volatile Map<String, PipelineTopics> pipelinesInScope = Map.of();

    public PipelineConfigLoader(JdbcTemplate jdbc, MonitorProperties properties) {
        this.jdbc = jdbc;
        this.properties = properties;
    }

    @PostConstruct
    public void load() {
        String groupInClause = scopeGroups().stream()
                .map(g -> "'" + g + "'")
                .reduce((a, b) -> a + "," + b)
                .orElseThrow(() -> new IllegalStateException(
                        "Unknown streamvault.monitor.group: " + properties.getGroup()
                                + " (expected 'platinum' or 'standard')"));

        String sql = "SELECT PIPELINE_ID, PIPELINE_GROUP, SOURCE_TOPIC, VALID_TOPIC, REJECT_TOPIC "
                + "FROM CONFIG.PIPELINE_CONFIG WHERE ACTIVE = TRUE AND PIPELINE_GROUP IN (" + groupInClause + ")";

        List<PipelineTopics> rows = jdbc.query(sql, (rs, rowNum) -> new PipelineTopics(
                rs.getString("PIPELINE_ID"),
                rs.getString("PIPELINE_GROUP"),
                rs.getString("SOURCE_TOPIC"),
                rs.getString("VALID_TOPIC"),
                rs.getString("REJECT_TOPIC")));

        Map<String, PipelineTopics> byId = new ConcurrentHashMap<>();
        for (PipelineTopics row : rows) {
            byId.put(row.pipelineId(), row);
        }
        this.pipelinesInScope = Map.copyOf(byId);

        log.info("Topic Monitor scope '{}' loaded {} active pipeline(s) across groups {}",
                properties.getGroup(), pipelinesInScope.size(), scopeGroups());
    }

    private Set<String> scopeGroups() {
        if (PLATINUM_GROUP.equalsIgnoreCase(properties.getGroup())) {
            return Set.of(PLATINUM_GROUP);
        }
        if ("standard".equalsIgnoreCase(properties.getGroup())) {
            return STANDARD_GROUPS;
        }
        return Set.of();
    }

    /** All topics (source+valid+reject, across every in-scope pipeline) this instance must consume. */
    public List<String> topicsToConsume() {
        return pipelinesInScope.values().stream()
                .flatMap(p -> java.util.stream.Stream.of(p.sourceTopic(), p.validTopic(), p.rejectTopic()))
                .distinct()
                .toList();
    }

    /** Whether a pipeline_id belongs to this instance's monitor scope — used by ManifestConsumer to filter. */
    public boolean isInScope(String pipelineId) {
        return pipelinesInScope.containsKey(pipelineId);
    }

    public int pipelineCount() {
        return pipelinesInScope.size();
    }
}
