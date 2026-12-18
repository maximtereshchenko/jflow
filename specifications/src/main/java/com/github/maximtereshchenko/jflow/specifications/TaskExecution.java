package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.Document;
import io.serverlessworkflow.api.types.TaskBase;

interface TaskExecution<T extends TaskBase> {
    ExecutionResult executionResult(
        JsonNode context,
        Document document,
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    );
}
