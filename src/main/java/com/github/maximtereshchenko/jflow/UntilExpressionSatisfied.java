package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.EventFilter;
import java.util.List;

final class UntilExpressionSatisfied implements CloudEventConsumptionCondition {

    private final String expression;
    private final ExpressionScope expressionScope;
    private final SmartExpressions smartExpressions;
    private final StartedTaskDescriptor startedTaskDescriptor;

    UntilExpressionSatisfied(
        String expression,
        SmartExpressions smartExpressions,
        ExpressionScope expressionScope,
        StartedTaskDescriptor startedTaskDescriptor
    ) {
        this.expression = expression;
        this.smartExpressions = smartExpressions;
        this.expressionScope = expressionScope;
        this.startedTaskDescriptor = startedTaskDescriptor;
    }

    @Override
    public List<EventFilter> eventFilters() {
        return List.of();
    }

    @Override
    public boolean shouldStop(List<CloudEventDescriptor> consumed, CloudEventDescriptor latest) {
        return smartExpressions.asBoolean(
            startedTaskDescriptor,
            expression,
            consumed,
            expressionScope
        );
    }
}
