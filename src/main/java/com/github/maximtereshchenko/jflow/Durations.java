package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.TimeoutAfter;
import io.temporal.failure.ApplicationFailure;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Optional;

final class Durations {

    private final SmartExpressions smartExpressions;

    Durations(SmartExpressions smartExpressions) {
        this.smartExpressions = smartExpressions;
    }

    Optional<Duration> duration(
        TimeoutAfter timeoutAfter,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (timeoutAfter == null) {
            return Optional.empty();
        }
        var durationInline = timeoutAfter.getDurationInline();
        if (durationInline != null) {
            return Optional.of(
                Duration.ofDays(durationInline.getDays())
                    .plusHours(durationInline.getHours())
                    .plusMinutes(durationInline.getMinutes())
                    .plusSeconds(durationInline.getSeconds())
                    .plusMillis(durationInline.getMilliseconds())
            );
        }
        var durationLiteral = timeoutAfter.getDurationLiteral();
        if (durationLiteral != null) {
            return Optional.of(isoLiteralDuration(durationLiteral));
        }
        return Optional.of(
            isoLiteralDuration(
                smartExpressions.asString(
                    timeoutAfter.getDurationExpression(),
                    input,
                    expressionScope
                )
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
