package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.TaskBase;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.CanceledFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

abstract class WorkflowAdapterActivity<T extends TaskBase> extends BaseActivity<T> {

    private final Durations durations;

    WorkflowAdapterActivity(
        Class<T> type,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        ObjectMapper objectMapper,
        StartedTimestampSource startedTimestampSource,
        Durations durations
    ) {
        super(
            type,
            smartExpressions,
            transformation,
            validation,
            objectMapper,
            startedTimestampSource
        );
        this.durations = durations;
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
        return durations
            .duration(
                timeout.getTaskTimeoutDefinition().getAfter(),
                startedTaskDescriptor.input(),
                expressionScope
            )
            .map(duration ->
                executionResultWithTimeout(
                    context,
                    taskDefinition,
                    startedTaskDescriptor,
                    expressionScope,
                    duration
                )
            )
            .orElseGet(() ->
                executionResult(
                    context,
                    taskDefinition,
                    startedTaskDescriptor,
                    expressionScope
                )
            );
    }

    private ExecutionResult executionResultWithTimeout(
        JsonNode context,
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        ExpressionScope expressionScope,
        Duration timeout
    ) {
        var reference = new AtomicReference<ExecutionResult>();
        var scope = Workflow.newCancellationScope(() ->
            reference.set(
                executionResult(
                    context,
                    taskDefinition,
                    startedTaskDescriptor,
                    expressionScope
                )
            )
        );
        Workflow.newTimer(timeout).thenApply(ignore -> {
            scope.cancel();
            return null;
        });
        try {
            scope.run();
        } catch (CanceledFailure e) {
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Task '%s' timed out after '%s'".formatted(
                    startedTaskDescriptor.name(),
                    timeout
                ),
                ErrorCode.TIMEOUT,
                e
            );
        }
        return reference.get();
    }
}
