package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.TaskBase;

abstract class StandaloneActivity<T extends TaskBase> extends BaseActivity<T> {

    StandaloneActivity(
        Class<T> type,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        ObjectMapper objectMapper,
        StartedTimestampSource startedTimestampSource
    ) {
        super(
            type,
            smartExpressions,
            transformation,
            validation,
            objectMapper,
            startedTimestampSource
        );
    }

    @Override
    final ExecutionResult executionResultWithTimeout(
        JsonNode context,
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return executionResult(
            context,
            taskDefinition,
            startedTaskDescriptor,
            expressionScope
        );
    }
}
