package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.EventFilter;
import java.util.ArrayList;
import java.util.List;

final class UntilAllFiltersMatched implements CloudEventConsumptionCondition {

    private final CloudEventMatcher cloudEventMatcher;
    private final JsonNode input;
    private final ExpressionScope expressionScope;
    private final List<EventFilter> remaining;

    UntilAllFiltersMatched(
        CloudEventMatcher cloudEventMatcher,
        JsonNode input,
        ExpressionScope expressionScope,
        List<EventFilter> eventFilters
    ) {
        this.cloudEventMatcher = cloudEventMatcher;
        this.input = input;
        this.expressionScope = expressionScope;
        this.remaining = new ArrayList<>(eventFilters);
    }

    @Override
    public List<EventFilter> eventFilters() {
        return List.of();
    }

    @Override
    public boolean shouldStop(List<CloudEventDescriptor> consumed, CloudEventDescriptor latest) {
        var iterator = remaining.listIterator();
        while (iterator.hasNext()) {
            var eventFilter = iterator.next();
            if (
                cloudEventMatcher.matches(eventFilter, consumed.getLast(), input, expressionScope)
            ) {
                iterator.remove();
                break;
            }
        }
        return remaining.isEmpty();
    }
}
