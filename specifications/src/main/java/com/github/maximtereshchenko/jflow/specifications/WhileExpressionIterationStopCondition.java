package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.ForTask;

final class WhileExpressionIterationStopCondition implements IterationStopCondition<ForTask> {

    private final SmartExpressions smartExpressions;

    WhileExpressionIterationStopCondition(SmartExpressions smartExpressions) {
        this.smartExpressions = smartExpressions;
    }

    @Override
    public boolean shouldContinue(
        ForTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var expression = taskDefinition.getWhile();
        if (expression == null) {
            return true;
        }
        return smartExpressions.asBoolean(
            startedTaskDescriptor,
            expression,
            input,
            expressionScope
        );
    }
}
