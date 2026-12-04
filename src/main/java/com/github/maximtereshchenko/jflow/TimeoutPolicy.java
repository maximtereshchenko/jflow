package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.TaskBase;
import java.util.function.Supplier;

interface TimeoutPolicy {
    <T extends TaskBase, R> R execute(
        JsonPointer jsonPointer,
        T taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope,
        Supplier<R> supplier
    );
}
