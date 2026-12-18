package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.*;
import io.serverlessworkflow.types.Errors;
import io.temporal.activity.ActivityOptions;
import io.temporal.api.enums.v1.TimeoutType;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.TemporalFailure;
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
    private final Durations durations;
    private final ApplicationFailures applicationFailures;
    private final ActivityOptions activityOptions;

    MultiTaskWorkflow(
        ExecutionPolicy executionPolicy,
        Durations durations,
        ApplicationFailures applicationFailures,
        ActivityOptions activityOptions
    ) {
        this.executionPolicy = executionPolicy;
        this.durations = durations;
        this.applicationFailures = applicationFailures;
        this.activityOptions = activityOptions;
    }

    ExecutionResult executionResult(
        JsonNode context,
        JsonPointer head,
        JsonPointer jsonPointer,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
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
                specificationWorkflowId,
                reusableComponents,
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
        var executionResult = aggregationPolicy.output(cancellationScope, promises, context);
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
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        JsonNode definition,
        List<TaskItem> taskItems,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var taskHead = head.append(jsonPointer);
        var taskItemArray = definition.at(jsonPointer);
        var executionResult = new ExecutionResult(context, input, FlowCommand.CONTINUE);
        var index = 0;
        while (index < taskItems.size()) {
            var taskItem = taskItems.get(index);
            var innerJsonPointer = JsonPointer.empty()
                .appendIndex(index)
                .appendProperty(taskItem.getName());
            var notStartedTaskDescriptor = new NotStartedTaskDescriptor(
                taskItem.getName(),
                taskHead.append(innerJsonPointer),
                taskItemArray.at(innerJsonPointer),
                executionResult.output()
            );
            var promise = promise(
                expressionScope,
                executionResult,
                specificationWorkflowId,
                reusableComponents,
                taskItem,
                notStartedTaskDescriptor
            );
            promises.add(promise);
            executionResult = executionPolicy.executionResult(promise, context, input);
            var next = index(
                notStartedTaskDescriptor,
                executionResult.flowDirective(),
                index,
                taskItems
            );
            if (next.isEmpty()) {
                return;
            }
            index = next.getAsInt();
        }
    }

    private ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        CallTask callTask,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var callHTTP = callTask.getCallHTTP();
        return newActivityStub(
            CallHttpActivity.class,
            callHTTP,
            notStartedTaskDescriptor,
            expressionScope
        ).executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            notStartedTaskDescriptor,
            expressionScope
        );
    }

    private ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        Task task,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var setTask = task.getSetTask();
        if (setTask != null) {
            return newActivityStub(
                SetActivity.class,
                setTask,
                notStartedTaskDescriptor,
                expressionScope
            ).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        var callTask = task.getCallTask();
        if (callTask != null) {
            return executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                callTask,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        var waitTask = task.getWaitTask();
        if (waitTask != null) {
            return Workflow.newChildWorkflowStub(WaitWorkflow.class).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        var doTask = task.getDoTask();
        if (doTask != null) {
            return Workflow.newChildWorkflowStub(DoWorkflow.class).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        var forTask = task.getForTask();
        if (forTask != null) {
            return Workflow.newChildWorkflowStub(ForWorkflow.class).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        var forkTask = task.getForkTask();
        if (forkTask != null) {
            return Workflow.newChildWorkflowStub(ForkWorkflow.class).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        var switchTask = task.getSwitchTask();
        if (switchTask != null) {
            return newActivityStub(
                SwitchActivity.class,
                switchTask,
                notStartedTaskDescriptor,
                expressionScope
            ).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        var raiseTask = task.getRaiseTask();
        if (raiseTask != null) {
            return newActivityStub(
                RaiseActivity.class,
                raiseTask,
                notStartedTaskDescriptor,
                expressionScope
            ).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        var tryTask = task.getTryTask();
        if (tryTask != null) {
            return Workflow.newChildWorkflowStub(TryWorkflow.class).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        var emitTask = task.getEmitTask();
        if (emitTask != null) {
            return newActivityStub(
                EmitActivity.class,
                emitTask,
                notStartedTaskDescriptor,
                expressionScope
            ).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        var listenTask = task.getListenTask();
        return newActivityStub(
            ListenActivity.class,
            listenTask,
            notStartedTaskDescriptor,
            expressionScope
        ).executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            notStartedTaskDescriptor,
            expressionScope
        );
    }

    private ExecutionResult executionResultWithTimeout(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        Task task,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        try {
            return executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                task,
                notStartedTaskDescriptor,
                expressionScope
            );
        } catch (TemporalFailure e) {
            throw switch (e.getCause()) {
                case TimeoutFailure timeoutFailure when (
                    timeoutFailure.getTimeoutType() == TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE
                ) -> applicationFailures.applicationFailure(
                    new ErrorDescriptor(
                        Errors.TIMEOUT,
                        notStartedTaskDescriptor,
                        "Operation timed out",
                        "Task '%s' timed out".formatted(notStartedTaskDescriptor.name())
                    ),
                    e
                );
                case ApplicationFailure applicationFailure when (
                    applicationFailure.getType().equals(ApplicationFailures.TYPE)
                ) -> applicationFailure;
                case null, default -> e;
            };
        }
    }

    private OptionalInt index(
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        FlowDirective flowDirective,
        int index,
        List<TaskItem> taskItems
    ) {
        return switch (flowDirective) {
            case FlowCommand.CONTINUE -> OptionalInt.of(index + 1);
            case FlowCommand.EXIT, FlowCommand.END -> OptionalInt.empty();
            case TaskNameDirective taskNameDirective -> OptionalInt.of(
                index(notStartedTaskDescriptor, taskItems, taskNameDirective)
            );
        };
    }

    private int index(
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        List<TaskItem> taskItems,
        TaskNameDirective taskNameDirective
    ) {
        for (var i = 0; i < taskItems.size(); i++) {
            if (taskItems.get(i).getName().equals(taskNameDirective.value())) {
                return i;
            }
        }
        throw applicationFailures.applicationFailure(
            new ErrorDescriptor(
                ErrorDescriptor.Standard.CONFIGURATION,
                notStartedTaskDescriptor,
                "Invalid flow directive",
                "Could not find task '%s'".formatted(taskNameDirective.value())
            )
        );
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
                        notStartedTaskDescriptor,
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

    private Promise<ExecutionResult> promise(
        ExpressionScope expressionScope,
        ExecutionResult executionResult,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        TaskItem taskItem,
        NotStartedTaskDescriptor notStartedTaskDescriptor
    ) {
        return Async.function(() ->
            executionResultWithTimeout(
                executionResult.context(),
                specificationWorkflowId,
                reusableComponents,
                taskItem.getTask(),
                notStartedTaskDescriptor,
                expressionScope
                    .withContext(executionResult.context())
                    .withInput(executionResult.output())
            )
        );
    }
}
