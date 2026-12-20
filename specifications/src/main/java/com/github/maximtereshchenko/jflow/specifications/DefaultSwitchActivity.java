package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.SwitchTask;

final class DefaultSwitchActivity implements SwitchActivity {

    private final SmartExpressions smartExpressions;
    private final FlowDirectives flowDirectives;

    DefaultSwitchActivity(SmartExpressions smartExpressions, FlowDirectives flowDirectives) {
        this.smartExpressions = smartExpressions;
        this.flowDirectives = flowDirectives;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        SwitchTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return new ExecutionResult(
            context,
            input,
            flowDirective(startedTaskDescriptor, taskDefinition, input, expressionScope)
        );
    }

    private FlowDirective flowDirective(
        StartedTaskDescriptor startedTaskDescriptor,
        SwitchTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        FlowDirective defaultFlowDirective = FlowCommand.CONTINUE;
        for (var switchItem : taskDefinition.getSwitch()) {
            var switchCase = switchItem.getSwitchCase();
            var expression = switchCase.getWhen();
            if (expression == null) {
                defaultFlowDirective = flowDirectives.flowDirective(switchCase.getThen());
            } else if (
                smartExpressions.asBoolean(
                    startedTaskDescriptor,
                    expression,
                    input,
                    expressionScope
                )
            ) {
                return flowDirectives.flowDirective(switchCase.getThen());
            }
        }
        return defaultFlowDirective;
    }
}
