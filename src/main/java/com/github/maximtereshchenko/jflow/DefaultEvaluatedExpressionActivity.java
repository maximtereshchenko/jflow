package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.List;

final class DefaultEvaluatedExpressionActivity
    implements EvaluatedExpressionActivity
{

    private final Expressions expressions;
    private final ObjectMapper objectMapper;

    DefaultEvaluatedExpressionActivity(
        Expressions expressions,
        ObjectMapper objectMapper
    ) {
        this.expressions = expressions;
        this.objectMapper = objectMapper;
    }

    @Override
    public boolean toBoolean(
        String expression,
        ExpressionVariables expressionVariables
    ) {
        var jsonNode = toJsonNode(expression, expressionVariables);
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

    @Override
    public String toString(
        String expression,
        ExpressionVariables expressionVariables
    ) {
        var jsonNode = toJsonNode(expression, expressionVariables);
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

    @Override
    public List<JsonNode> toList(
        String expression,
        ExpressionVariables expressionVariables
    ) {
        var jsonNode = toJsonNode(expression, expressionVariables);
        if (!jsonNode.isArray()) {
            throw ApplicationFailure.newNonRetryableFailure(
                "Expression '%s' evaluated to non-array".formatted(expression),
                ErrorCode.VALIDATION
            );
        }
        return toList(jsonNode);
    }

    @Override
    public JsonNode toJsonNode(
        Object object,
        ExpressionVariables expressionVariables
    ) {
        return expressions.evaluated(
            objectMapper.valueToTree(object),
            expressionVariables
        );
    }

    private List<JsonNode> toList(JsonNode array) {
        var list = new ArrayList<JsonNode>();
        for (var jsonNode : array) {
            list.add(jsonNode);
        }
        return list;
    }
}
