package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.TaskBase;
import java.util.function.Supplier;

interface TimeoutPolicy {
    <T extends TaskBase, R> R execute(
        T taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope,
        Supplier<R> supplier
    );
}
