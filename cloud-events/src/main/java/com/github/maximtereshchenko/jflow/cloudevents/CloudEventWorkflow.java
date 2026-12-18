package com.github.maximtereshchenko.jflow.cloudevents;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import io.temporal.workflowstreams.WorkflowStreamState;

@WorkflowInterface
public interface CloudEventWorkflow {
    @WorkflowMethod
    void start(WorkflowStreamState workflowStreamState);
}
