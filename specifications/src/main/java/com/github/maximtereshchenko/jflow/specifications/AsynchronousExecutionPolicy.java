package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.workflow.Promise;

final class AsynchronousExecutionPolicy implements ExecutionPolicy {

    @Override
    public ExecutionResult executionResult(
        Promise<ExecutionResult> promise,
        JsonNode context,
        JsonNode input
    ) {
        return new ExecutionResult(context, input, FlowCommand.CONTINUE);
    }
}
