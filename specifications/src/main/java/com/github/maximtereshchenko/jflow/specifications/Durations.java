package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.TimeoutAfter;
import io.serverlessworkflow.types.Errors;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Optional;

final class Durations {

    private final SmartExpressions smartExpressions;
    private final ApplicationFailures applicationFailures;

    Durations(SmartExpressions smartExpressions, ApplicationFailures applicationFailures) {
        this.smartExpressions = smartExpressions;
        this.applicationFailures = applicationFailures;
    }

    Optional<Duration> duration(
        ReferencedDescriptor referencedDescriptor,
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
            return Optional.of(isoLiteralDuration(referencedDescriptor, durationLiteral));
        }
        return Optional.of(
            isoLiteralDuration(
                referencedDescriptor,
                smartExpressions.asString(
                    referencedDescriptor,
                    timeoutAfter.getDurationExpression(),
                    input,
                    expressionScope
                )
            )
        );
    }

    private Duration isoLiteralDuration(
        ReferencedDescriptor referencedDescriptor,
        String isoLiteral
    ) {
        try {
            return Duration.parse(isoLiteral);
        } catch (DateTimeParseException e) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.VALIDATION,
                    referencedDescriptor,
                    "Invalid duration",
                    "Could not parse ISO-8601 literal '%s'".formatted(isoLiteral)
                ),
                e
            );
        }
    }
}
