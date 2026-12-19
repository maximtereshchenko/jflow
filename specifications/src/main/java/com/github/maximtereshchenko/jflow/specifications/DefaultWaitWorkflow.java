package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.WaitTask;
import io.temporal.workflow.Workflow;

public final class DefaultWaitWorkflow implements TaskExecutionStrategy<WaitTask>, WaitWorkflow {

    private final TaskExecution<WaitTask> taskExecution;
    private final Durations durations;

    public DefaultWaitWorkflow() {
        this.taskExecution = new TaskExecution<>(
            WaitTask.class,
            StartedTimestampSource.WORKFLOW,
            Dependencies.INSTANCE.taskTimeoutPolicy,
            this,
            Dependencies.INSTANCE.smartExpressions,
            Dependencies.INSTANCE.transformation,
            Dependencies.INSTANCE.validation,
            Dependencies.INSTANCE.flowDirectives,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.objectMapper
        );
        this.durations = Dependencies.INSTANCE.durations;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return taskExecution.executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            notStartedTaskDescriptor,
            expressionScope
        );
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
