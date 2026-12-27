package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.ListenTo;
import io.serverlessworkflow.api.types.Schedule;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

@WorkflowInterface
public interface ScheduleOnWorkflow {
    @WorkflowMethod
    void run(
        WorkflowDefinitionId workflowDefinitionId,
        ListenTo listenTo,
        Schedule.ScheduleOnReadAs readAs
    );
}
