package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.TaskBase;

abstract class WorkflowAdapterActivity<T extends TaskBase> extends BaseActivity<T> {

    private final Timeouts timeouts;

    WorkflowAdapterActivity(
        Class<T> type,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        ObjectMapper objectMapper,
        StartedTimestampSource startedTimestampSource,
        Timeouts timeouts
    ) {
        super(
            type,
            smartExpressions,
            transformation,
            validation,
            objectMapper,
            startedTimestampSource
        );
        this.timeouts = timeouts;
    }

    @Override
    ExecutionResult executionResultWithTimeout(
        JsonNode context,
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var timeout = taskDefinition.getTimeout();
        if (timeout == null) {
            return executionResult(
                context,
                taskDefinition,
                startedTaskDescriptor,
                expressionScope
            );
        }
        return timeouts.execute(
            timeout.getTaskTimeoutDefinition(),
            startedTaskDescriptor.input(),
            expressionScope,
            () ->
                executionResult(
                    context,
                    taskDefinition,
                    startedTaskDescriptor,
                    expressionScope
                )
        );
    }
}
