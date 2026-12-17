package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.EventFilter;
import io.serverlessworkflow.api.types.EventProperties;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

final class CloudEventConsumption {

    private final CloudEventConsumptionCondition cloudEventConsumptionCondition;
    private final List<CloudEventDescriptor> cloudEventDescriptors;
    private final CloudEventMatcher cloudEventMatcher;
    private final List<EventFilter> eventFilters;
    private final ExpressionScope expressionScope;
    private final JsonNode input;
    private final JsonPointer jsonPointer;

    CloudEventConsumption(
        List<EventFilter> eventFilters,
        CloudEventMatcher cloudEventMatcher,
        CloudEventConsumptionCondition cloudEventConsumptionCondition,
        JsonPointer jsonPointer,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        this.eventFilters = eventFilters;
        this.cloudEventMatcher = cloudEventMatcher;
        this.cloudEventConsumptionCondition = cloudEventConsumptionCondition;
        this.jsonPointer = jsonPointer;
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
        for (var i = 0; i < eventFilters.size(); i++) {
            if (
                cloudEventMatcher.matches(
                    eventFilters.get(i),
                    cloudEventDescriptor,
                    jsonPointer.appendIndex(i),
                    input,
                    expressionScope
                )
            ) {
                return true;
            }
        }
        return false;
    }
}
