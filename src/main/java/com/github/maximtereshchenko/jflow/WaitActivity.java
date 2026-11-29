package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.WaitTask;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.time.format.DateTimeParseException;

final class WaitActivity extends BaseActivity<WaitTask> {

    private final SmartExpressions smartExpressions;

    WaitActivity(SmartExpressions smartExpressions, ObjectMapper objectMapper) {
        super(smartExpressions, objectMapper);
        this.smartExpressions = smartExpressions;
    }

    @Override
    long startedTimestampEpochMilliseconds() {
        return Workflow.currentTimeMillis();
    }

    @Override
    ExecutionResult executionResult(
        JsonNode context,
        WaitTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        Workflow.sleep(duration(taskDefinition, input, expressionScope));
        return new ExecutionResult(context, input);
    }

    private Duration duration(
        WaitTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var wait = taskDefinition.getWait();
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
            smartExpressions.asString(
                wait.getDurationExpression(),
                input,
                expressionScope
            )
        );
    }

    private Duration isoLiteralDuration(String isoLiteral) {
        try {
            return Duration.parse(isoLiteral);
        } catch (DateTimeParseException e) {
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Could not parse ISO-8601 literal '%s'".formatted(isoLiteral),
                ErrorCode.VALIDATION,
                e
            );
        }
    }
}
