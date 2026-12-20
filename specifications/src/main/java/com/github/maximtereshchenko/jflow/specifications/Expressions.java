package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;

interface Expressions {
    JsonNode evaluated(
        ReferencedDescriptor referencedDescriptor,
        Object object,
        Object input,
        ExpressionScope expressionScope
    );
}
