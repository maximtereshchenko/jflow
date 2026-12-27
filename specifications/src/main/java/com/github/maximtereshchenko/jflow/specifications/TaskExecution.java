package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.TaskBase;

@FunctionalInterface
interface TaskExecution<T extends TaskBase> {
    ExecutionResult executionResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    );
}
