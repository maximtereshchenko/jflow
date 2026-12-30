package com.github.maximtereshchenko.jflow.specifications;

import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.failure.ChildWorkflowFailure;
import io.temporal.workflow.ChildWorkflowCancellationType;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class DefaultScheduleAfterWorkflow implements ScheduleAfterWorkflow {

    private static final Logger LOGGER = LoggerFactory.getLogger(
        DefaultScheduleAfterWorkflow.class
    );

    @Override
    public void run(WorkflowDefinitionId workflowDefinitionId, Duration delay) {
        try {
            Workflow.newUntypedChildWorkflowStub(
                workflowDefinitionId.toString(),
                ChildWorkflowOptions.newBuilder()
                    .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON)
                    .setCancellationType(ChildWorkflowCancellationType.ABANDON)
                    .build()
            ).execute(Void.class);
        } catch (ChildWorkflowFailure e) {
            LOGGER.debug("Workflow '{}' failed", workflowDefinitionId, e);
        }
        Workflow.sleep(delay);
        Workflow.continueAsNew(workflowDefinitionId, delay);
    }
}
