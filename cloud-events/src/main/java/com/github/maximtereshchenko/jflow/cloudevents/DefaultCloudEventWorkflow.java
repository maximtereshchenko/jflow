package com.github.maximtereshchenko.jflow.cloudevents;

import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInit;
import io.temporal.workflowstreams.WorkflowStream;
import io.temporal.workflowstreams.WorkflowStreamState;
import java.time.Duration;

public final class DefaultCloudEventWorkflow implements CloudEventWorkflow {

    private final WorkflowStream workflowStream;

    @WorkflowInit
    public DefaultCloudEventWorkflow(WorkflowStreamState workflowStreamState) {
        this.workflowStream = WorkflowStream.newInstance(workflowStreamState);
    }

    @Override
    public void start(WorkflowStreamState workflowStreamState) {
        Workflow.await(() -> Workflow.getInfo().isContinueAsNewSuggested());
        var current = workflowStream.getState(Duration.ofMinutes(15));
        workflowStream.truncate(current.baseOffset + current.log.size() - 1000);
        workflowStream.continueAsNew(truncated -> new Object[] { truncated });
    }
}
