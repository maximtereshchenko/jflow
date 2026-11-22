package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.*;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.List;

abstract class SequentialWorkflow {

    ExpressionVariables execute(
        List<TaskItem> taskItems,
        ExpressionVariables expressionVariables
    ) {
        var current = expressionVariables;
        for (var taskItem : taskItems) {
            switch (taskItem.getTask().get()) {
                case SetTask setTask -> current = current.with(
                    Workflow.newActivityStub(SetActivity.class).execute(
                        setTask,
                        current
                    )
                );
                case WaitTask waitTask -> Workflow.sleep(
                    duration(waitTask, current)
                );
                case DoTask doTask -> current = current.with(
                    Workflow.newChildWorkflowStub(DoWorkflow.class).execute(
                        doTask,
                        current
                    )
                );
                case ForTask forTask -> current = current.with(
                    Workflow.newChildWorkflowStub(ForWorkflow.class).execute(
                        forTask,
                        current
                    )
                );
                default -> throw new IllegalStateException();
            }
        }
        return current;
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
            Workflow.newLocalActivityStub(EvaluatedExpressionActivity.class)
                .evaluated(wait.getDurationExpression(), expressionVariables)
                .asText()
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
