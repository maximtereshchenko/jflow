package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.workflow.Promise;

final class SynchronousExecutionPolicy implements ExecutionPolicy {

    @Override
    public ExecutionResult executionResult(
        Promise<ExecutionResult> promise,
        JsonNode context,
        JsonNode input
    ) {
        return promise.get();
    }
}
