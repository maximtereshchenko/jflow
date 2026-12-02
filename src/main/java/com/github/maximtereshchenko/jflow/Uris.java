package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.failure.ApplicationFailure;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;

final class Uris {

    private final Pattern pattern = Pattern.compile("\\{(?<name>[^}]*)}");

    String uri(String template, JsonNode input) {
        return pattern
            .matcher(template)
            .replaceAll(matchResult -> value(template, matchResult, input));
    }

    private String value(
        String template,
        MatchResult matchResult,
        JsonNode input
    ) {
        var value = input.get(matchResult.group("name"));
        if (value == null || value.isNull()) {
            return "";
        }
        if (value.isTextual() || value.isNumber() || value.isBoolean()) {
            return value.asText();
        }
        throw ApplicationFailure.newNonRetryableFailure(
            "Could not template URI '%s' with input:%n%s".formatted(
                template,
                input.toPrettyString()
            ),
            ErrorCode.EXPRESSION
        );
    }
}
