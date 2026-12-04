package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.activity.ActivityInterface;

@ActivityInterface
public interface ExpressionsActivity {
    JsonNode evaluated(
        JsonPointer jsonPointer,
        Object object,
        Object input,
        ExpressionScope expressionScope
    );
}
