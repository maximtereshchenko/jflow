package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.*;
import io.serverlessworkflow.types.Errors;
import io.temporal.activity.ActivityOptions;
import io.temporal.api.enums.v1.TimeoutType;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.TemporalFailure;
import io.temporal.failure.TimeoutFailure;
import io.temporal.workflow.Workflow;
import java.util.Optional;

final class TaskScheduler {

    private final Durations durations;
    private final ActivityOptions activityOptions;
    private final ApplicationFailures applicationFailures;

    TaskScheduler(
        Durations durations,
        ActivityOptions activityOptions,
        ApplicationFailures applicationFailures
    ) {
        this.durations = durations;
        this.activityOptions = activityOptions;
        this.applicationFailures = applicationFailures;
    }

    ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        Task task,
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

    private ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        CallTask callTask,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var callHTTP = callTask.getCallHTTP();
        if (callHTTP != null) {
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
        return Workflow.newChildWorkflowStub(CallFunctionWorkflow.class).executionResult(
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
        if (task.getWaitTask() != null) {
            return Workflow.newChildWorkflowStub(WaitWorkflow.class).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        if (task.getDoTask() != null) {
            return Workflow.newChildWorkflowStub(DoWorkflow.class).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        if (task.getForTask() != null) {
            return Workflow.newChildWorkflowStub(ForWorkflow.class).executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                expressionScope
            );
        }
        if (task.getForkTask() != null) {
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
        if (task.getTryTask() != null) {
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
        return Workflow.newChildWorkflowStub(ListenWorkflow.class).executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            notStartedTaskDescriptor,
            expressionScope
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
}
