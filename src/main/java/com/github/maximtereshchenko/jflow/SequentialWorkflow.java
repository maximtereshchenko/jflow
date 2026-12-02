package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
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
            executionResult = executionResult(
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

    private ExecutionResult executionResult(
        JsonNode context,
        Task task,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return switch (task.get()) {
            case SetTask _ -> Workflow.newActivityStub(
                SetActivity.class,
                Dependencies.INSTANCE.activityOptions
            ).executionResult(
                context,
                notStartedTaskDescriptor,
                expressionScope
            );
            case CallTask callTask -> switch (callTask.get()) {
                case CallHTTP _ -> Workflow.newActivityStub(
                    CallHttpActivity.class,
                    Dependencies.INSTANCE.activityOptions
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
}
