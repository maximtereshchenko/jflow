package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.SetTask;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

@ActivityInterface
public interface SetActivity {
    @ActivityMethod(name = "Set")
    ExecutionResult executionResult(
        JsonNode context,
        SetTask taskDefinition,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    );
}
