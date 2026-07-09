package com.bank.streamvault.preprocessor.authorization;

import com.bank.streamvault.preprocessor.alert.AlertService;
import com.bank.streamvault.preprocessor.model.PipelineConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeAclsResult;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 *
 * Section 5.2: "Preprocessor verifies its own READ ACL per source topic at
 * startup (AdminClient describeAcls); a pipeline failing the check is
 * skipped + alerted, others start normally." TopologyBuilder calls
 * {@link #hasReadAccess(PipelineConfig)} once per pipeline before adding its
 * sub-topology and excludes it from the shared Topology on failure — a
 * missing/misconfigured ACL for one pipeline must never prevent the other
 * ~50 pipelines in this group's Deployment from starting (Section 7.4).
 */
@Slf4j
@Component
public class TopicAuthorizationChecker {

    private final AdminClient adminClient;
    private final AlertService alertService;

    public TopicAuthorizationChecker(AdminClient adminClient, AlertService alertService) {
        this.adminClient = adminClient;
        this.alertService = alertService;
    }

    public boolean hasReadAccess(PipelineConfig pipelineConfig) {
        String topic = pipelineConfig.getSourceTopic();
        try {
            AclBindingFilter filter = new AclBindingFilter(
                    new ResourcePatternFilter(ResourceType.TOPIC, topic, PatternType.LITERAL),
                    new AccessControlEntryFilter(null, null, AclOperation.READ, AclPermissionType.ALLOW));

            DescribeAclsResult result = adminClient.describeAcls(filter);
            boolean allowed = !result.values().get(15, TimeUnit.SECONDS).isEmpty();

            if (!allowed) {
                log.error("Pipeline '{}' has no ALLOW+READ ACL on source topic '{}' — skipping this pipeline, others unaffected",
                        pipelineConfig.getPipelineId(), topic);
                alertService.raise(pipelineConfig.getPipelineId(),
                        "READ ACL check failed for source topic '" + topic + "' — pipeline skipped at startup");
            }
            return allowed;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Interrupted while checking ACLs for pipeline '{}'", pipelineConfig.getPipelineId());
            alertService.raise(pipelineConfig.getPipelineId(), "ACL check interrupted — pipeline skipped");
            return false;
        } catch (ExecutionException | TimeoutException e) {
            log.error("Failed to describe ACLs for topic '{}' (pipeline '{}'): {}",
                    topic, pipelineConfig.getPipelineId(), e.getMessage());
            alertService.raise(pipelineConfig.getPipelineId(),
                    "ACL check failed for source topic '" + topic + "': " + e.getMessage() + " — pipeline skipped");
            return false;
        }
    }
}
