package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.SetTask;

final class DefaultSetActivity implements SetActivity {

    private final SmartExpressions smartExpressions;

    DefaultSetActivity(SmartExpressions smartExpressions) {
        this.smartExpressions = smartExpressions;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        SetTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return new ExecutionResult(
            context,
            smartExpressions.evaluated(
                startedTaskDescriptor,
                taskDefinition.getSet().get(),
                input,
                expressionScope
            ),
            FlowCommand.CONTINUE
        );
    }
}
