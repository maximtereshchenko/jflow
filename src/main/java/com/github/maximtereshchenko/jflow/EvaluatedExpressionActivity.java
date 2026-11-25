package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.activity.ActivityInterface;
import java.util.List;

@ActivityInterface
public interface EvaluatedExpressionActivity {
    boolean toBoolean(
        String expression,
        ExpressionVariables expressionVariables
    );

    String toString(String expression, ExpressionVariables expressionVariables);

    List<JsonNode> toList(
        String expression,
        ExpressionVariables expressionVariables
    );

    JsonNode toJsonNode(Object object, ExpressionVariables expressionVariables);
}
