package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;

final class DefaultEvaluatedExpressionActivity
    implements EvaluatedExpressionActivity
{

    private final Expressions expressions;

    DefaultEvaluatedExpressionActivity(Expressions expressions) {
        this.expressions = expressions;
    }

    @Override
    public JsonNode evaluated(
        String expression,
        ExpressionVariables expressionVariables
    ) {
        return expressions.evaluated(expression, expressionVariables);
    }
}
