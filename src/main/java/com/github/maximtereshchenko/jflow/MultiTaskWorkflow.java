package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.*;
import io.temporal.activity.ActivityOptions;
import io.temporal.api.enums.v1.TimeoutType;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.TimeoutFailure;
import io.temporal.workflow.Async;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

final class MultiTaskWorkflow {

    private final ExecutionPolicy executionPolicy;
    private final WaitActivity waitActivity;
    private final Durations durations;
    private final ActivityOptions activityOptions;

    MultiTaskWorkflow(
        ExecutionPolicy executionPolicy,
        WaitActivity waitActivity,
        Durations durations,
        ActivityOptions activityOptions
    ) {
        this.executionPolicy = executionPolicy;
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
        ExpressionScope expressionScope,
        AggregationPolicy aggregationPolicy
    ) {
        var promises = new ArrayList<Promise<ExecutionResult>>();
        var cancellationScope = Workflow.newCancellationScope(() ->
            collectPromises(
                promises,
                context,
                head,
                jsonPointer,
                definition,
                taskItems,
                input,
                expressionScope
            )
        );
        cancellationScope.run();
        if (promises.isEmpty()) {
            return new ExecutionResult(context, input, FlowCommand.CONTINUE);
        }
        var executionResult = aggregationPolicy.output(
            cancellationScope,
            promises,
            context
        );
        if (executionResult.flowDirective() == FlowCommand.EXIT) {
            return new ExecutionResult(
                executionResult.context(),
                executionResult.output(),
                FlowCommand.CONTINUE
            );
        }
        return executionResult;
    }

    private void collectPromises(
        List<Promise<ExecutionResult>> promises,
        JsonNode context,
        JsonPointer head,
        JsonPointer jsonPointer,
        JsonNode definition,
        List<TaskItem> taskItems,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var taskHead = head.append(jsonPointer);
        var taskItemArray = definition.at(jsonPointer);
        var promise = Async.function(() ->
            new ExecutionResult(context, input, FlowCommand.CONTINUE)
        );
        var index = -1;
        while (true) {
            var executionResult = executionPolicy.executionResult(
                promise,
                context,
                input
            );
            var next = index(executionResult.flowDirective(), index, taskItems);
            if (next.isEmpty()) {
                return;
            }
            index = next.getAsInt();
            var taskItem = taskItems.get(index);
            var innerJsonPointer = JsonPointer.empty()
                .appendIndex(index)
                .appendProperty(taskItem.getName());
            promise = Async.function(() ->
                executionResultWithTimeout(
                    executionResult.context(),
                    taskItem.getTask(),
                    new NotStartedTaskDescriptor(
                        taskItem.getName(),
                        taskHead.append(innerJsonPointer),
                        taskItemArray.at(innerJsonPointer),
                        executionResult.output()
                    ),
                    expressionScope
                        .withContext(executionResult.context())
                        .withInput(executionResult.output())
                )
            );
            promises.add(promise);
        }
    }

    private OptionalInt index(
        FlowDirective flowDirective,
        int index,
        List<TaskItem> taskItems
    ) {
        return switch (flowDirective) {
            case FlowCommand.CONTINUE -> {
                var next = index + 1;
                if (next == taskItems.size()) {
                    yield OptionalInt.empty();
                }
                yield OptionalInt.of(next);
            }
            case FlowCommand.EXIT, FlowCommand.END -> OptionalInt.empty();
            case TaskNameDirective taskNameDirective -> OptionalInt.of(
                index(taskItems, taskNameDirective)
            );
        };
    }

    private int index(
        List<TaskItem> taskItems,
        TaskNameDirective taskNameDirective
    ) {
        for (var i = 0; i < taskItems.size(); i++) {
            if (taskItems.get(i).getName().equals(taskNameDirective.value())) {
                return i;
            }
        }
        throw ApplicationFailure.newNonRetryableFailure(
            "Could not find task '%s'".formatted(taskNameDirective.value()),
            ErrorCode.CONFIGURATION
        );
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
            case ForkTask _ -> Workflow.newChildWorkflowStub(
                ForkWorkflow.class
            ).executionResult(
                context,
                notStartedTaskDescriptor,
                expressionScope
            );
            case SwitchTask switchTask -> newActivityStub(
                SwitchActivity.class,
                switchTask,
                notStartedTaskDescriptor,
                expressionScope
            ).executionResult(
                context,
                notStartedTaskDescriptor,
                expressionScope
            );
            case RaiseTask raiseTask -> newActivityStub(
                RaiseActivity.class,
                raiseTask,
                notStartedTaskDescriptor,
                expressionScope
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
