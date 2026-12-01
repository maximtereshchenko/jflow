package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.SetTask;

final class DefaultSetActivity
    extends StandaloneActivity<SetTask>
    implements SetActivity
{

    private final SmartExpressions smartExpressions;

    DefaultSetActivity(
        SmartExpressions smartExpressions,
        ObjectMapper objectMapper
    ) {
        super(
            SetTask.class,
            smartExpressions,
            objectMapper,
            StartedTimestampSource.ACTIVITY
        );
        this.smartExpressions = smartExpressions;
    }

    @Override
    ExecutionResult executionResult(
        JsonNode context,
        SetTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return new ExecutionResult(
            context,
            smartExpressions.evaluated(
                taskDefinition.getSet().get(),
                input,
                expressionScope
            )
        );
    }
}
