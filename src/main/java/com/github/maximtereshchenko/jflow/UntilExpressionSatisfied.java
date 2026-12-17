package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import io.serverlessworkflow.api.types.EventFilter;
import java.util.List;

final class UntilExpressionSatisfied implements CloudEventConsumptionCondition {

    private final String expression;
    private final ExpressionScope expressionScope;
    private final JsonPointer jsonPointer;
    private final SmartExpressions smartExpressions;

    UntilExpressionSatisfied(
        String expression,
        SmartExpressions smartExpressions,
        JsonPointer jsonPointer,
        ExpressionScope expressionScope
    ) {
        this.expression = expression;
        this.smartExpressions = smartExpressions;
        this.jsonPointer = jsonPointer;
        this.expressionScope = expressionScope;
    }

    @Override
    public List<EventFilter> eventFilters() {
        return List.of();
    }

    @Override
    public boolean shouldStop(List<CloudEventDescriptor> consumed, CloudEventDescriptor latest) {
        return smartExpressions.asBoolean(jsonPointer, expression, consumed, expressionScope);
    }
}
