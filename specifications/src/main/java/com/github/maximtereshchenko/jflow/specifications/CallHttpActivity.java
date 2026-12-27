package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.CallHTTP;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

@ActivityInterface
public interface CallHttpActivity {
    @ActivityMethod(name = "CallHttp")
    ExecutionResult executionResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        CallHTTP taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    );
}
