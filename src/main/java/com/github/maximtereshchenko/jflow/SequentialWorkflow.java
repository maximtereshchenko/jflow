package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.*;
import io.temporal.activity.ActivityOptions;
import io.temporal.api.enums.v1.TimeoutType;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.TimeoutFailure;
import io.temporal.workflow.Workflow;
import java.util.List;
import java.util.Optional;

final class SequentialWorkflow {

    private final WaitActivity waitActivity;
    private final Durations durations;
    private final ActivityOptions activityOptions;

    SequentialWorkflow(
        WaitActivity waitActivity,
        Durations durations,
        ActivityOptions activityOptions
    ) {
        this.waitActivity = waitActivity;
        this.durations = durations;
        this.activityOptions = activityOptions;
    }

    ExecutionResult executionResult(
        JsonNode context,
        JsonPointer head,
        JsonPointer jsonPointer,
        JsonNode definition,
        List<TaskItem> taskItems,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var executionResult = new ExecutionResult(context, input);
        var taskScope = expressionScope;
        var taskHead = head.append(jsonPointer);
        var taskItemArray = definition.at(jsonPointer);
        for (var i = 0; i < taskItems.size(); i++) {
            var taskItem = taskItems.get(i);
            var innerJsonPointer = JsonPointer.empty()
                .appendIndex(i)
                .appendProperty(taskItem.getName());
            executionResult = executionResultWithTimeout(
                executionResult.context(),
                taskItem.getTask(),
                new NotStartedTaskDescriptor(
                    taskItem.getName(),
                    taskHead.append(innerJsonPointer),
                    taskItemArray.at(innerJsonPointer),
                    executionResult.output()
                ),
                taskScope
            );
            taskScope = taskScope.withContext(executionResult.context());
        }
        return executionResult;
    }

    private ExecutionResult executionResultWithTimeout(
        JsonNode context,
        Task task,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        try {
            return executionResult(
                context,
                task,
                notStartedTaskDescriptor,
                expressionScope
            );
        } catch (ActivityFailure e) {
            if (
                e.getCause() instanceof TimeoutFailure timeoutFailure &&
                timeoutFailure.getTimeoutType() ==
                    TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE
            ) {
                throw ApplicationFailure.newNonRetryableFailureWithCause(
                    "Task '%s' timed out".formatted(
                        notStartedTaskDescriptor.name()
                    ),
                    ErrorCode.TIMEOUT,
                    e
                );
            }
            throw e;
        }
    }

    private ExecutionResult executionResult(
        JsonNode context,
        Task task,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return switch (task.get()) {
            case SetTask setTask -> newActivityStub(
                SetActivity.class,
                setTask,
                notStartedTaskDescriptor,
                expressionScope
            ).executionResult(
                context,
                notStartedTaskDescriptor,
                expressionScope
            );
            case CallTask callTask -> switch (callTask.get()) {
                case CallHTTP callHTTP -> newActivityStub(
                    CallHttpActivity.class,
                    callHTTP,
                    notStartedTaskDescriptor,
                    expressionScope
                ).executionResult(
                    context,
                    notStartedTaskDescriptor,
                    expressionScope
                );
                default -> throw new IllegalStateException();
            };
            case WaitTask _ -> waitActivity.executionResult(
                context,
                notStartedTaskDescriptor,
                expressionScope
            );
            case DoTask _ -> Workflow.newChildWorkflowStub(
                DoWorkflow.class
            ).executionResult(
                context,
                notStartedTaskDescriptor,
                expressionScope
            );
            case ForTask _ -> Workflow.newChildWorkflowStub(
                ForWorkflow.class
            ).executionResult(
                context,
                notStartedTaskDescriptor,
                expressionScope
            );
            default -> throw new IllegalStateException();
        };
    }

    private <T> T newActivityStub(
        Class<T> type,
        TaskBase task,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return Workflow.newActivityStub(
            type,
            Optional.ofNullable(task.getTimeout())
                .map(TaskTimeout::getTaskTimeoutDefinition)
                .map(Timeout::getAfter)
                .flatMap(timeoutAfter ->
                    durations.duration(
                        timeoutAfter,
                        notStartedTaskDescriptor.input(),
                        expressionScope
                    )
                )
                .map(duration ->
                    ActivityOptions.newBuilder(activityOptions)
                        .setStartToCloseTimeout(duration)
                        .build()
                )
                .orElse(activityOptions)
        );
    }
}
