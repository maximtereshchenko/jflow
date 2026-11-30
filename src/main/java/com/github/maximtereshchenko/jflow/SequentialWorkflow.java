package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.*;
import io.temporal.workflow.Workflow;
import java.util.List;

final class SequentialWorkflow {

    private final WaitActivity waitActivity;

    SequentialWorkflow(WaitActivity waitActivity) {
        this.waitActivity = waitActivity;
    }

    ExecutionResult executionResult(
        JsonNode context,
        List<TaskItem> taskItems,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var executionResult = new ExecutionResult(context, input);
        var taskScope = expressionScope;
        for (var taskItem : taskItems) {
            executionResult = executionResult(
                executionResult.context(),
                taskItem.getTask(),
                new NotStartedTaskDescriptor(
                    taskItem.getName(),
                    executionResult.output()
                ),
                taskScope
            );
            taskScope = taskScope.withContext(executionResult.context());
        }
        return executionResult;
    }

    private ExecutionResult executionResult(
        JsonNode context,
        Task task,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return switch (task.get()) {
            case SetTask setTask -> Workflow.newActivityStub(
                SetActivity.class,
                Dependencies.INSTANCE.activityOptions
            ).executionResult(
                context,
                setTask,
                notStartedTaskDescriptor,
                expressionScope
            );
            case WaitTask waitTask -> waitActivity.executionResult(
                context,
                waitTask,
                notStartedTaskDescriptor,
                expressionScope
            );
            case DoTask doTask -> Workflow.newChildWorkflowStub(
                DoWorkflow.class,
                Dependencies.INSTANCE.childWorkflowOptions
            ).executionResult(
                context,
                doTask,
                notStartedTaskDescriptor,
                expressionScope
            );
            case ForTask forTask -> Workflow.newChildWorkflowStub(
                ForWorkflow.class,
                Dependencies.INSTANCE.childWorkflowOptions
            ).executionResult(
                context,
                forTask,
                notStartedTaskDescriptor,
                expressionScope
            );
            default -> throw new IllegalStateException();
        };
    }
}
