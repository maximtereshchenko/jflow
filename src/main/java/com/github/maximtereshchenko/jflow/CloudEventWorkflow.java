package com.github.maximtereshchenko.jflow;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import io.temporal.workflowstreams.WorkflowStreamState;

@WorkflowInterface
public interface CloudEventWorkflow {
    String NAME = CloudEventWorkflow.class.getSimpleName(); // todo configuration (task queue, workflow id)

    @WorkflowMethod
    void start(WorkflowStreamState workflowStreamState);
}
