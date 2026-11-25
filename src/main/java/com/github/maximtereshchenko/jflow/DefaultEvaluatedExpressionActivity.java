package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.List;

final class DefaultEvaluatedExpressionActivity
    implements EvaluatedExpressionActivity
{

    private final Expressions expressions;

    DefaultEvaluatedExpressionActivity(Expressions expressions) {
        this.expressions = expressions;
    }

    @Override
    public boolean toBoolean(
        String expression,
        ExpressionVariables expressionVariables
    ) {
        var jsonNode = expressions.evaluated(expression, expressionVariables);
        if (!jsonNode.isBoolean()) {
            throw ApplicationFailure.newNonRetryableFailure(
                "Expression '%s' evaluated to non-boolean",
                ErrorCode.VALIDATION,
                expression
            );
        }
        return jsonNode.asBoolean();
    }

    @Override
    public String toString(
        String expression,
        ExpressionVariables expressionVariables
    ) {
        var jsonNode = expressions.evaluated(expression, expressionVariables);
        if (!jsonNode.isTextual()) {
            throw ApplicationFailure.newNonRetryableFailure(
                "Expression '%s' evaluated to non-boolean",
                ErrorCode.VALIDATION,
                expression
            );
        }
        return jsonNode.asText();
    }

    @Override
    public List<JsonNode> toList(
        String expression,
        ExpressionVariables expressionVariables
    ) {
        var jsonNode = expressions.evaluated(expression, expressionVariables);
        if (!jsonNode.isArray()) {
            throw ApplicationFailure.newNonRetryableFailure(
                "Expression '%s' evaluated to non-array",
                ErrorCode.VALIDATION,
                expression
            );
        }
        return toList(jsonNode);
    }

    private List<JsonNode> toList(JsonNode array) {
        var list = new ArrayList<JsonNode>();
        for (var jsonNode : array) {
            list.add(jsonNode);
        }
        return list;
    }
}
