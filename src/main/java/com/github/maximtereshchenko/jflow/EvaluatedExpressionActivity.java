package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.activity.ActivityInterface;

@ActivityInterface
public interface EvaluatedExpressionActivity {
    JsonNode evaluated(
        String expression,
        ExpressionVariables expressionVariables
    );
}
