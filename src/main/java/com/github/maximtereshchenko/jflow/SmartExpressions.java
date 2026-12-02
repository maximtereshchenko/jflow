package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

final class SmartExpressions implements ExpressionsActivity {

    private final ExpressionsActivity original;

    SmartExpressions(ExpressionsActivity original) {
        this.original = original;
    }

    @Override
    public JsonNode evaluated(
        Object object,
        Object input,
        ExpressionScope expressionScope
    ) {
        return original.evaluated(object, input, expressionScope);
    }

    boolean asBoolean(
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(expression, input, expressionScope);
        if (!jsonNode.isBoolean()) {
            throw applicationFailure("non-boolean", expression, jsonNode);
        }
        return jsonNode.asBoolean();
    }

    String asString(
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(expression, input, expressionScope);
        if (!jsonNode.isTextual()) {
            throw applicationFailure("non-string", expression, jsonNode);
        }
        return jsonNode.asText();
    }

    List<JsonNode> asList(
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(expression, input, expressionScope);
        if (!jsonNode.isArray()) {
            throw applicationFailure("non-array", expression, jsonNode);
        }
        var list = new ArrayList<JsonNode>();
        for (var item : jsonNode) {
            list.add(item);
        }
        return list;
    }

    Map<String, String> asMap(
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(expression, input, expressionScope);
        if (!jsonNode.isObject()) {
            throw nonObjectFailure(expression, jsonNode);
        }
        var map = new HashMap<String, String>();
        for (var entry : jsonNode.properties()) {
            var value = entry.getValue();
            if (!value.isTextual()) {
                throw nonObjectFailure(expression, jsonNode);
            }
            map.put(entry.getKey(), value.asText());
        }
        return map;
    }

    private ApplicationFailure applicationFailure(
        String result,
        String expression,
        JsonNode jsonNode
    ) {
        return ApplicationFailure.newNonRetryableFailure(
            "Expression '%s' evaluated to %s:%n%s".formatted(
                expression,
                result,
                jsonNode.toPrettyString()
            ),
            ErrorCode.VALIDATION
        );
    }

    private ApplicationFailure nonObjectFailure(
        String expression,
        JsonNode jsonNode
    ) {
        return applicationFailure("non-object", expression, jsonNode);
    }
}
