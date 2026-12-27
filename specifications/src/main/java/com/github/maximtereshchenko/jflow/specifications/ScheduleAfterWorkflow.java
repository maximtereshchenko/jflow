package com.github.maximtereshchenko.jflow.specifications;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.time.Duration;

@WorkflowInterface
public interface ScheduleAfterWorkflow {
    @WorkflowMethod
    void run(WorkflowDefinitionId workflowDefinitionId, Duration delay);
}
