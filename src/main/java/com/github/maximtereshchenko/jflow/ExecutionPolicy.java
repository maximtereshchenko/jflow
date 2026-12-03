package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.workflow.Promise;

interface ExecutionPolicy {
    ExecutionResult executionResult(
        Promise<ExecutionResult> promise,
        JsonNode context,
        JsonNode input
    );
}
