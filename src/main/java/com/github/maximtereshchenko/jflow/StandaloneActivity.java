package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.TaskBase;

abstract class StandaloneActivity<T extends TaskBase> extends BaseActivity<T> {

    StandaloneActivity(
        SmartExpressions smartExpressions,
        ObjectMapper objectMapper,
        StartedTimestampSource startedTimestampSource
    ) {
        super(smartExpressions, objectMapper, startedTimestampSource);
    }

    @Override
    public final ExecutionResult executionResult(
        JsonNode context,
        T taskDefinition,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return executionResultWithoutTimeout(
            context,
            taskDefinition,
            notStartedTaskDescriptor,
            expressionScope
        );
    }
}
