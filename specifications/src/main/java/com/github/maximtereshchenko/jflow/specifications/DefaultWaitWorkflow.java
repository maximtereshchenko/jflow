package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.WaitTask;
import io.temporal.workflow.Workflow;

public final class DefaultWaitWorkflow implements WaitWorkflow {

    private final Durations durations;

    public DefaultWaitWorkflow() {
        this.durations = Dependencies.INSTANCE.durations;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        WaitTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        durations
            .duration(startedTaskDescriptor, taskDefinition.getWait(), input, expressionScope)
            .ifPresent(Workflow::sleep);
        return new ExecutionResult(context, input, FlowCommand.CONTINUE);
    }
}
