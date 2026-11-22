package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.SetTask;
import io.serverlessworkflow.api.types.WaitTask;
import io.temporal.common.converter.EncodedValues;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.DynamicWorkflow;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.time.format.DateTimeParseException;

public final class SpecificationWorkflow implements DynamicWorkflow {

    @Override
    public Object execute(EncodedValues args) {
        var expressionVariables = new ExpressionVariables(
            args.get(JsonNode.class)
        );
        for (var taskItem : specification().getDo()) {
            switch (taskItem.getTask().get()) {
                case SetTask setTask -> expressionVariables =
                    expressionVariables.withTaskInput(
                        Workflow.newActivityStub(SetActivity.class).execute(
                            setTask,
                            expressionVariables
                        )
                    );
                case WaitTask waitTask -> Workflow.sleep(
                    duration(waitTask, expressionVariables)
                );
                default -> throw new IllegalStateException();
            }
        }
        return expressionVariables.taskInput();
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
            Workflow.newLocalActivityStub(ExpressionsActivity.class)
                .expressions()
                .evaluated(wait.getDurationExpression(), expressionVariables)
                .asText()
        );
    }

    private Duration isoLiteralDuration(String isoLiteral) {
        try {
            return Duration.parse(isoLiteral);
        } catch (DateTimeParseException e) {
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Could not parse ISO-8601 literal '%s'".formatted(isoLiteral),
                "https://open-workflow-specification.org/spec/1.0.0/errors/validation",
                e
            );
        }
    }

    private io.serverlessworkflow.api.types.Workflow specification() {
        var chunks = Workflow.getInfo().getWorkflowType().split(":");
        return Workflow.newLocalActivityStub(
            SpecificationActivity.class
        ).specification(chunks[0], chunks[1], chunks[2]);
    }
}
