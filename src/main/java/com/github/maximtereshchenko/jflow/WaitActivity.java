package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.WaitTask;
import io.temporal.workflow.Workflow;

final class WaitActivity extends WorkflowAdapterActivity<WaitTask> {

    private final Durations durations;

    WaitActivity(
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        ObjectMapper objectMapper,
        Durations durations,
        Timeouts timeouts
    ) {
        super(
            WaitTask.class,
            smartExpressions,
            transformation,
            validation,
            objectMapper,
            StartedTimestampSource.WORKFLOW_CURRENT_TIME,
            timeouts
        );
        this.durations = durations;
    }

    @Override
    ExecutionResult executionResult(
        JsonNode context,
        WaitTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        durations
            .duration(taskDefinition.getWait(), input, expressionScope)
            .ifPresent(Workflow::sleep);
        return new ExecutionResult(context, input);
    }
}
