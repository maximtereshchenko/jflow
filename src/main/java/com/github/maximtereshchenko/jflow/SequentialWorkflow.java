package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.*;
import java.util.List;

final class SequentialWorkflow {

    private final SetActivity setActivity;
    private final DoWorkflow doWorkflow;
    private final ForWorkflow forWorkflow;
    private final WaitActivity waitActivity;

    SequentialWorkflow(
        SetActivity setActivity,
        DoWorkflow doWorkflow,
        ForWorkflow forWorkflow,
        WaitActivity waitActivity
    ) {
        this.setActivity = setActivity;
        this.doWorkflow = doWorkflow;
        this.forWorkflow = forWorkflow;
        this.waitActivity = waitActivity;
    }

    JsonNode output(
        List<TaskItem> taskItems,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var output = input;
        for (var taskItem : taskItems) {
            output = output(
                taskItem.getTask(),
                new NotStartedTaskDescriptor(taskItem.getName(), output),
                expressionScope
            );
        }
        return output;
    }

    private JsonNode output(
        Task task,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return switch (task.get()) {
            case SetTask setTask -> setActivity.output(
                setTask,
                notStartedTaskDescriptor,
                expressionScope
            );
            case WaitTask waitTask -> waitActivity.output(
                waitTask,
                notStartedTaskDescriptor,
                expressionScope
            );
            case DoTask doTask -> doWorkflow.output(
                doTask,
                notStartedTaskDescriptor,
                expressionScope
            );
            case ForTask forTask -> forWorkflow.output(
                forTask,
                notStartedTaskDescriptor,
                expressionScope
            );
            default -> throw new IllegalStateException();
        };
    }
}
