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
        SmartExpressions smartExpressions,
        Durations durations,
        StartedTimestampSource startedTimestampSource,
        ObjectMapper objectMapper
    ) {
        super(smartExpressions, objectMapper, startedTimestampSource);
        this.durations = durations;
    }

    public final ExecutionResult executionResult(
        JsonNode context,
        T taskDefinition,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var timeout = taskDefinition.getTimeout();
        if (timeout == null) {
            return executionResultWithoutTimeout(
                context,
                taskDefinition,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        return durations
            .duration(
                timeout.getTaskTimeoutDefinition().getAfter(),
                notStartedTaskDescriptor.input(),
                expressionScope
            )
            .map(duration ->
                executionResultWithTimeout(
                    context,
                    taskDefinition,
                    notStartedTaskDescriptor,
                    expressionScope,
                    duration
                )
            )
            .orElseGet(() ->
                executionResultWithoutTimeout(
                    context,
                    taskDefinition,
                    notStartedTaskDescriptor,
                    expressionScope
                )
            );
    }

    private ExecutionResult executionResultWithTimeout(
        JsonNode context,
        T taskDefinition,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope,
        Duration timeout
    ) {
        var reference = new AtomicReference<ExecutionResult>();
        var scope = Workflow.newCancellationScope(() ->
            reference.set(
                executionResultWithoutTimeout(
                    context,
                    taskDefinition,
                    notStartedTaskDescriptor,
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
                    notStartedTaskDescriptor.name(),
                    timeout
                ),
                ErrorCode.TIMEOUT,
                e
            );
        }
        return reference.get();
    }
}
