package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.WaitTask;
import io.temporal.workflow.Workflow;

final class WaitActivity extends WorkflowAdapterActivity<WaitTask> {

    private final Durations durations;

    WaitActivity(
        SmartExpressions smartExpressions,
        ObjectMapper objectMapper,
        Durations durations
    ) {
        super(
            smartExpressions,
            durations,
            StartedTimestampSource.WORKFLOW_CURRENT_TIME,
            objectMapper
        );
        this.durations = durations;
    }

    @Override
    ExecutionResult executionResult(
        JsonNode context,
        WaitTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        durations
            .duration(taskDefinition.getWait(), input, expressionScope)
            .ifPresent(Workflow::sleep);
        return new ExecutionResult(context, input);
    }
}
