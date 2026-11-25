package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.*;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.List;

abstract class SequentialWorkflow {

    private final SetActivity setActivity = Workflow.newActivityStub(
        SetActivity.class
    );
    private final DoWorkflow doWorkflow = Workflow.newChildWorkflowStub(
        DoWorkflow.class
    );
    private final ForWorkflow forWorkflow = Workflow.newChildWorkflowStub(
        ForWorkflow.class
    );
    private final EvaluatedExpressionActivity evaluatedExpressionActivity =
        Workflow.newLocalActivityStub(EvaluatedExpressionActivity.class);

    ExpressionVariables execute(
        List<TaskItem> taskItems,
        ExpressionVariables expressionVariables
    ) {
        var current = expressionVariables;
        for (var taskItem : taskItems) {
            if (
                taskItem.getTask().get() instanceof TaskBase taskBase &&
                enabled(taskBase, current)
            ) {
                current = execute(
                    taskBase,
                    current.withTaskInput(transformed(taskBase, current))
                );
            }
        }
        return current;
    }

    private JsonNode transformed(
        TaskBase taskBase,
        ExpressionVariables expressionVariables
    ) {
        var input = taskBase.getInput();
        if (input == null) {
            return expressionVariables.taskInput();
        }
        var from = input.getFrom();
        var expression = from.getString();
        if (expression != null) {
            return evaluatedExpressionActivity.toJsonNode(
                expression,
                expressionVariables
            );
        }
        return evaluatedExpressionActivity.toJsonNode(
            from.getObject(),
            expressionVariables
        );
    }

    private boolean enabled(
        TaskBase task,
        ExpressionVariables expressionVariables
    ) {
        var expression = task.getIf();
        if (expression == null) {
            return true;
        }
        return evaluatedExpressionActivity.toBoolean(
            expression,
            expressionVariables
        );
    }

    private ExpressionVariables execute(
        TaskBase task,
        ExpressionVariables expressionVariables
    ) {
        var next = switch (task) {
            case SetTask setTask -> expressionVariables.withTaskInput(
                setActivity.execute(setTask, expressionVariables)
            );
            case WaitTask waitTask -> {
                Workflow.sleep(duration(waitTask, expressionVariables));
                yield expressionVariables;
            }
            case DoTask doTask -> expressionVariables.with(
                doWorkflow.execute(doTask, expressionVariables)
            );
            case ForTask forTask -> expressionVariables.with(
                forWorkflow.execute(forTask, expressionVariables)
            );
            default -> throw new IllegalStateException();
        };
        return next.withRawTaskInput(next.taskInput());
    }

    private Duration duration(
        WaitTask waitTask,
        ExpressionVariables expressionVariables
    ) {
        var wait = waitTask.getWait();
        var durationInline = wait.getDurationInline();
        if (durationInline != null) {
            return Duration.ofDays(durationInline.getDays())
                .plusHours(durationInline.getHours())
                .plusMinutes(durationInline.getMinutes())
                .plusSeconds(durationInline.getSeconds())
                .plusMillis(durationInline.getMilliseconds());
        }
        var durationLiteral = wait.getDurationLiteral();
        if (durationLiteral != null) {
            return isoLiteralDuration(durationLiteral);
        }
        return isoLiteralDuration(
            evaluatedExpressionActivity.toString(
                wait.getDurationExpression(),
                expressionVariables
            )
        );
    }

    private Duration isoLiteralDuration(String isoLiteral) {
        try {
            return Duration.parse(isoLiteral);
        } catch (DateTimeParseException e) {
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Could not parse ISO-8601 literal '%s'",
                ErrorCode.VALIDATION,
                e,
                isoLiteral
            );
        }
    }
}
