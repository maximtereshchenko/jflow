package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

@ActivityInterface
public interface SwitchActivity {
    @ActivityMethod(name = "Switch")
    ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    );
}
