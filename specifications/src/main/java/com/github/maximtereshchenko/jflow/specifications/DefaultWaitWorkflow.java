package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.Document;
import io.serverlessworkflow.api.types.WaitTask;
import io.temporal.workflow.Workflow;

public final class DefaultWaitWorkflow implements TaskExecution<WaitTask>, WaitWorkflow {

    private final TaskActivity<WaitTask> activity;
    private final Durations durations;

    public DefaultWaitWorkflow() {
        this.activity = new TaskActivity<>(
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
        Document document,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return activity.executionResult(
            context,
            document,
            notStartedTaskDescriptor,
            expressionScope
        );
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        Document document,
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
