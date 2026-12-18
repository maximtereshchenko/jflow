package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import io.serverlessworkflow.api.types.*;
import java.util.HashMap;
import java.util.Map;

final class CloudEventMatcher {

    private final SmartExpressions smartExpressions;
    private final Uris uris;
    private final StartedTaskDescriptor startedTaskDescriptor;
    private final Map<String, JsonNode> correlations;

    CloudEventMatcher(
        SmartExpressions smartExpressions,
        Uris uris,
        StartedTaskDescriptor startedTaskDescriptor
    ) {
        this.smartExpressions = smartExpressions;
        this.uris = uris;
        this.startedTaskDescriptor = startedTaskDescriptor;
        this.correlations = new HashMap<>();
    }

    boolean matches(
        EventFilter eventFilter,
        CloudEventDescriptor cloudEventDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return (
            matchesEventProperties(
                eventFilter.getWith(),
                cloudEventDescriptor,
                input,
                expressionScope
            ) &&
            matchesEventFilterCorrelate(
                eventFilter.getCorrelate(),
                cloudEventDescriptor,
                input,
                expressionScope
            )
        );
    }

    private boolean contains(JsonNode expected, JsonNode actual) {
        if (actual == null) {
            return false;
        }
        if (!expected.isObject()) {
            return expected.equals(actual);
        }
        return expected
            .properties()
            .stream()
            .allMatch(entry -> contains(entry.getValue(), actual.get(entry.getKey())));
    }

    private JsonNode expectation(
        String name,
        CorrelateProperty correlateProperty,
        JsonNode jsonNode,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var expect = correlateProperty.getExpect();
        if (expect == null) {
            return correlations.computeIfAbsent(name, _ -> jsonNode);
        }
        return smartExpressions.evaluated(startedTaskDescriptor, expect, input, expressionScope);
    }

    private boolean matches(JsonNode evaluated, JsonNode jsonNode) {
        return (
            (evaluated.isBoolean() && evaluated.asBoolean()) ||
            (!evaluated.isBoolean() && evaluated.equals(jsonNode))
        );
    }

    private boolean matches(Object value, JsonNode jsonNode, ExpressionScope expressionScope) {
        if (value instanceof Boolean booleanValue) {
            return BooleanNode.valueOf(booleanValue).equals(jsonNode);
        }
        return matches(
            smartExpressions.evaluated(startedTaskDescriptor, value, jsonNode, expressionScope),
            jsonNode
        );
    }

    private boolean matches(String expected, String actual) {
        return expected == null || expected.equals(actual);
    }

    private boolean matchesCorrelateProperty(
        String name,
        CorrelateProperty correlateProperty,
        CloudEventDescriptor cloudEventDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = smartExpressions.evaluated(
            startedTaskDescriptor,
            correlateProperty.getFrom(),
            cloudEventDescriptor,
            expressionScope
        );
        return jsonNode.equals(
            expectation(name, correlateProperty, jsonNode, input, expressionScope)
        );
    }

    private boolean matchesData(
        EventData eventData,
        CloudEventDescriptor cloudEventDescriptor,
        ExpressionScope expressionScope
    ) {
        if (eventData == null) {
            return true;
        }
        var jsonNode = smartExpressions.evaluated(
            startedTaskDescriptor,
            eventData.get(),
            cloudEventDescriptor.data(),
            expressionScope
        );
        if (jsonNode.isBoolean()) {
            return jsonNode.asBoolean();
        }
        return contains(jsonNode, cloudEventDescriptor.data());
    }

    private boolean matchesDataschema(
        EventDataschema eventDataschema,
        CloudEventDescriptor cloudEventDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventDataschema == null) {
            return true;
        }
        var expression = eventDataschema.getExpressionDataSchema();
        if (expression != null) {
            return smartExpressions.asBoolean(
                startedTaskDescriptor,
                expression,
                cloudEventDescriptor.dataschema(),
                expressionScope
            );
        }
        return uris
            .uri(startedTaskDescriptor, eventDataschema.getLiteralDataSchema(), input)
            .equals(cloudEventDescriptor.dataschema());
    }

    private boolean matchesEventFilterCorrelate(
        EventFilterCorrelate eventFilterCorrelate,
        CloudEventDescriptor cloudEventDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventFilterCorrelate == null) {
            return true;
        }
        return eventFilterCorrelate
            .getAdditionalProperties()
            .entrySet()
            .stream()
            .allMatch(entry ->
                matchesCorrelateProperty(
                    entry.getKey(),
                    entry.getValue(),
                    cloudEventDescriptor,
                    input,
                    expressionScope
                )
            );
    }

    private boolean matchesEventProperties(
        EventProperties eventProperties,
        CloudEventDescriptor cloudEventDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventProperties == null) {
            return true;
        }
        return (
            matches(eventProperties.getId(), cloudEventDescriptor.id()) &&
            matchesSource(
                eventProperties.getSource(),
                cloudEventDescriptor,
                input,
                expressionScope
            ) &&
            matches(eventProperties.getType(), cloudEventDescriptor.type()) &&
            matchesTime(eventProperties.getTime(), cloudEventDescriptor, expressionScope) &&
            matches(eventProperties.getSubject(), cloudEventDescriptor.subject()) &&
            matches(eventProperties.getDatacontenttype(), cloudEventDescriptor.datacontenttype()) &&
            matchesDataschema(
                eventProperties.getDataschema(),
                cloudEventDescriptor,
                input,
                expressionScope
            ) &&
            matchesData(eventProperties.getData(), cloudEventDescriptor, expressionScope) &&
            matchesExtensionContextAttributes(
                eventProperties.getAdditionalProperties(),
                cloudEventDescriptor,
                expressionScope
            )
        );
    }

    private boolean matchesExtensionContextAttributes(
        Map<String, Object> additionalProperties,
        CloudEventDescriptor cloudEventDescriptor,
        ExpressionScope expressionScope
    ) {
        for (var entry : additionalProperties.entrySet()) {
            var jsonNode = cloudEventDescriptor.extensionContextAttributes().get(entry.getKey());
            if (jsonNode == null || !matches(entry.getValue(), jsonNode, expressionScope)) {
                return false;
            }
        }
        return true;
    }

    private boolean matchesSource(
        EventSource eventSource,
        CloudEventDescriptor cloudEventDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventSource == null) {
            return true;
        }
        var expression = eventSource.getRuntimeExpression();
        if (expression != null) {
            return smartExpressions.asBoolean(
                startedTaskDescriptor,
                expression,
                cloudEventDescriptor.source(),
                expressionScope
            );
        }
        return uris
            .uri(startedTaskDescriptor, eventSource.getUriTemplate(), input)
            .equals(cloudEventDescriptor.source());
    }

    private boolean matchesTime(
        EventTime eventTime,
        CloudEventDescriptor cloudEventDescriptor,
        ExpressionScope expressionScope
    ) {
        if (eventTime == null) {
            return true;
        }
        var expression = eventTime.getRuntimeExpression();
        if (expression != null) {
            return smartExpressions.asBoolean(
                startedTaskDescriptor,
                expression,
                cloudEventDescriptor.time(),
                expressionScope
            );
        }
        return eventTime.getLiteralTime().toInstant().equals(cloudEventDescriptor.time());
    }
}
