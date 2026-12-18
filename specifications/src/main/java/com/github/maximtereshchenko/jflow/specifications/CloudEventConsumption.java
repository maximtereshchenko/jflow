package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.EventFilter;
import io.serverlessworkflow.api.types.EventProperties;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

final class CloudEventConsumption {

    private final List<EventFilter> eventFilters;
    private final CloudEventMatcher cloudEventMatcher;
    private final CloudEventConsumptionCondition cloudEventConsumptionCondition;
    private final JsonNode input;
    private final ExpressionScope expressionScope;
    private final List<CloudEventDescriptor> cloudEventDescriptors;

    CloudEventConsumption(
        List<EventFilter> eventFilters,
        CloudEventMatcher cloudEventMatcher,
        CloudEventConsumptionCondition cloudEventConsumptionCondition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        this.eventFilters = eventFilters;
        this.cloudEventMatcher = cloudEventMatcher;
        this.cloudEventConsumptionCondition = cloudEventConsumptionCondition;
        this.input = input;
        this.expressionScope = expressionScope;
        this.cloudEventDescriptors = new ArrayList<>();
    }

    Set<String> cloudEventTypes() {
        return Stream.of(eventFilters, cloudEventConsumptionCondition.eventFilters())
            .flatMap(Collection::stream)
            .map(EventFilter::getWith)
            .filter(Objects::nonNull)
            .map(EventProperties::getType)
            .filter(Objects::nonNull)
            .collect(Collectors.toSet());
    }

    Optional<List<CloudEventDescriptor>> onNext(CloudEventDescriptor cloudEventDescriptor) {
        if (anyMatches(cloudEventDescriptor)) {
            cloudEventDescriptors.add(cloudEventDescriptor);
        }
        if (
            cloudEventConsumptionCondition.shouldStop(cloudEventDescriptors, cloudEventDescriptor)
        ) {
            return Optional.of(cloudEventDescriptors);
        }
        return Optional.empty();
    }

    private boolean anyMatches(CloudEventDescriptor cloudEventDescriptor) {
        return eventFilters
            .stream()
            .anyMatch(eventFilter ->
                cloudEventMatcher.matches(eventFilter, cloudEventDescriptor, input, expressionScope)
            );
    }
}
