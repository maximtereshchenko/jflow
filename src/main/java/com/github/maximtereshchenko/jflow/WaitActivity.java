package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.WaitTask;
import io.temporal.workflow.Workflow;

final class WaitActivity implements TaskExecution<WaitTask> {

    private final TaskActivity<WaitTask> activity;
    private final Durations durations;

    WaitActivity(
        TaskTimeoutPolicy taskTimeoutPolicy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper,
        Durations durations
    ) {
        this.activity = new TaskActivity<>(
            WaitTask.class,
            StartedTimestampSource.WORKFLOW_CURRENT_TIME,
            taskTimeoutPolicy,
            this,
            smartExpressions,
            transformation,
            validation,
            flowDirectives,
            applicationFailures,
            objectMapper
        );
        this.durations = durations;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        WaitTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        durations
            .duration(
                startedTaskDescriptor.reference().appendProperty("wait"),
                taskDefinition.getWait(),
                input,
                expressionScope
            )
            .ifPresent(Workflow::sleep);
        return new ExecutionResult(context, input, FlowCommand.CONTINUE);
    }

    ExecutionResult executionResult(
        JsonNode context,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return activity.executionResult(
            context,
            notStartedTaskDescriptor,
            expressionScope
        );
    }
}
