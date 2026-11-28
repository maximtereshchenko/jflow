package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.activity.ActivityInterface;

@ActivityInterface
public interface ExpressionsActivity {
    JsonNode evaluated(
        Object object,
        Object input,
        ExpressionScope expressionScope
    );
}
