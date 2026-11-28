package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.List;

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
            throw ApplicationFailure.newNonRetryableFailure(
                "Expression '%s' evaluated to non-boolean".formatted(
                    expression
                ),
                ErrorCode.VALIDATION
            );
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
            throw ApplicationFailure.newNonRetryableFailure(
                "Expression '%s' evaluated to non-boolean".formatted(
                    expression
                ),
                ErrorCode.VALIDATION
            );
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
            throw ApplicationFailure.newNonRetryableFailure(
                "Expression '%s' evaluated to non-array".formatted(expression),
                ErrorCode.VALIDATION
            );
        }
        return asList(jsonNode);
    }

    private List<JsonNode> asList(JsonNode array) {
        var list = new ArrayList<JsonNode>();
        for (var jsonNode : array) {
            list.add(jsonNode);
        }
        return list;
    }
}
