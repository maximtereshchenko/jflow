package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.RunTask;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

@WorkflowInterface
public interface RunSpecificationWorkflow {
    @WorkflowMethod
    ExecutionResult executionResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        RunTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    );
}
