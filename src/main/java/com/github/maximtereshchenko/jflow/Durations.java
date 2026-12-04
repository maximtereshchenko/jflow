package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.TimeoutAfter;
import io.serverlessworkflow.types.Errors;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Optional;

final class Durations {

    private final SmartExpressions smartExpressions;
    private final ApplicationFailures applicationFailures;

    Durations(
        SmartExpressions smartExpressions,
        ApplicationFailures applicationFailures
    ) {
        this.smartExpressions = smartExpressions;
        this.applicationFailures = applicationFailures;
    }

    Optional<Duration> duration(
        JsonPointer jsonPointer,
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
            return Optional.of(
                isoLiteralDuration(jsonPointer, durationLiteral)
            );
        }
        return Optional.of(
            isoLiteralDuration(
                jsonPointer,
                smartExpressions.asString(
                    jsonPointer,
                    timeoutAfter.getDurationExpression(),
                    input,
                    expressionScope
                )
            )
        );
    }

    private Duration isoLiteralDuration(
        JsonPointer jsonPointer,
        String isoLiteral
    ) {
        try {
            return Duration.parse(isoLiteral);
        } catch (DateTimeParseException e) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.VALIDATION,
                    jsonPointer,
                    "Invalid duration",
                    "Could not parse ISO-8601 literal '%s'".formatted(
                        isoLiteral
                    )
                ),
                e
            );
        }
    }
}
