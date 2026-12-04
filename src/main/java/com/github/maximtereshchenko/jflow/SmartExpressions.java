package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.types.Errors;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

final class SmartExpressions implements ExpressionsActivity {

    private final ExpressionsActivity original;
    private final ApplicationFailures applicationFailures;

    SmartExpressions(
        ExpressionsActivity original,
        ApplicationFailures applicationFailures
    ) {
        this.original = original;
        this.applicationFailures = applicationFailures;
    }

    private ApplicationFailure applicationFailure(
        JsonPointer jsonPointer,
        String result,
        String expression,
        JsonNode jsonNode
    ) {
        return applicationFailures.applicationFailure(
            new ErrorDescriptor(
                Errors.VALIDATION,
                jsonPointer,
                "Invalid expression result",
                "Expression '%s' evaluated to %s:%n%s".formatted(
                    expression,
                    result,
                    jsonNode.toPrettyString()
                )
            )
        );
    }

    boolean asBoolean(
        JsonPointer jsonPointer,
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(
            jsonPointer,
            expression,
            input,
            expressionScope
        );
        if (!jsonNode.isBoolean()) {
            throw applicationFailure(
                jsonPointer,
                "non-boolean",
                expression,
                jsonNode
            );
        }
        return jsonNode.asBoolean();
    }

    List<JsonNode> asList(
        JsonPointer jsonPointer,
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(
            jsonPointer,
            expression,
            input,
            expressionScope
        );
        if (!jsonNode.isArray()) {
            throw applicationFailure(
                jsonPointer,
                "non-array",
                expression,
                jsonNode
            );
        }
        var list = new ArrayList<JsonNode>();
        for (var item : jsonNode) {
            list.add(item);
        }
        return list;
    }

    Map<String, String> asMap(
        JsonPointer jsonPointer,
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(
            jsonPointer,
            expression,
            input,
            expressionScope
        );
        if (!jsonNode.isObject()) {
            throw nonObjectFailure(jsonPointer, expression, jsonNode);
        }
        var map = new HashMap<String, String>();
        for (var entry : jsonNode.properties()) {
            var value = entry.getValue();
            if (!value.isTextual()) {
                throw nonObjectFailure(jsonPointer, expression, jsonNode);
            }
            map.put(entry.getKey(), value.asText());
        }
        return map;
    }

    String asString(
        JsonPointer jsonPointer,
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(
            jsonPointer,
            expression,
            input,
            expressionScope
        );
        if (!jsonNode.isTextual()) {
            throw applicationFailure(
                jsonPointer,
                "non-string",
                expression,
                jsonNode
            );
        }
        return jsonNode.asText();
    }

    @Override
    public JsonNode evaluated(
        JsonPointer jsonPointer,
        Object object,
        Object input,
        ExpressionScope expressionScope
    ) {
        return original.evaluated(jsonPointer, object, input, expressionScope);
    }

    private ApplicationFailure nonObjectFailure(
        JsonPointer jsonPointer,
        String expression,
        JsonNode jsonNode
    ) {
        return applicationFailure(
            jsonPointer,
            "non-object",
            expression,
            jsonNode
        );
    }
}
