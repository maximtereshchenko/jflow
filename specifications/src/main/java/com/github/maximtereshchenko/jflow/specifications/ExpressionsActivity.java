package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.activity.ActivityInterface;

@ActivityInterface
public interface ExpressionsActivity {
    JsonNode evaluated(
        ReferencedDescriptor referencedDescriptor,
        Object object,
        Object input,
        ExpressionScope expressionScope
    );
}
