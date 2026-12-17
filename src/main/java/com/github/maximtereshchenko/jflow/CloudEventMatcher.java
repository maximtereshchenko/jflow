package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.*;
import java.util.HashMap;
import java.util.Map;

final class CloudEventMatcher {

    private final Map<String, JsonNode> correlations;
    private final SmartExpressions smartExpressions;
    private final Uris uris;

    CloudEventMatcher(SmartExpressions smartExpressions, Uris uris) {
        this.smartExpressions = smartExpressions;
        this.uris = uris;
        this.correlations = new HashMap<>();
    }

    boolean matches(
        EventFilter eventFilter,
        CloudEventDescriptor cloudEventDescriptor,
        JsonPointer jsonPointer,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return (
            matchesEventProperties(
                eventFilter.getWith(),
                cloudEventDescriptor,
                jsonPointer.appendProperty("with"),
                input,
                expressionScope
            ) &&
            matchesEventFilterCorrelate(
                eventFilter.getCorrelate(),
                cloudEventDescriptor,
                jsonPointer.appendProperty("correlate"),
                input,
                expressionScope
            )
        );
    }

    private JsonNode expectation(
        String name,
        CorrelateProperty correlateProperty,
        JsonNode jsonNode,
        JsonPointer jsonPointer,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var expect = correlateProperty.getExpect();
        if (expect == null) {
            return correlations.computeIfAbsent(name, _ -> jsonNode);
        }
        return smartExpressions.evaluated(
            jsonPointer.appendProperty("expect"),
            expect,
            input,
            expressionScope
        );
    }

    private boolean matches(JsonNode expected, JsonNode actual) {
        if (actual == null) {
            return false;
        }
        if (!expected.isObject()) {
            return expected.equals(actual);
        }
        return expected
            .properties()
            .stream()
            .allMatch(entry -> matches(entry.getValue(), actual.get(entry.getKey())));
    }

    private boolean matches(String expected, String actual) {
        return expected == null || expected.equals(actual);
    }

    private boolean matchesCorrelateProperty(
        String name,
        CorrelateProperty correlateProperty,
        CloudEventDescriptor cloudEventDescriptor,
        JsonPointer jsonPointer,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = smartExpressions.evaluated(
            jsonPointer.appendProperty("from"),
            correlateProperty.getFrom(),
            cloudEventDescriptor,
            expressionScope
        );
        return jsonNode.equals(
            expectation(name, correlateProperty, jsonNode, jsonPointer, input, expressionScope)
        );
    }

    private boolean matchesData(
        EventData eventData,
        CloudEventDescriptor cloudEventDescriptor,
        JsonPointer jsonPointer,
        ExpressionScope expressionScope
    ) {
        if (eventData == null) {
            return true;
        }
        var jsonNode = smartExpressions.evaluated(
            jsonPointer,
            eventData.get(),
            cloudEventDescriptor.data(),
            expressionScope
        );
        if (jsonNode.isBoolean()) {
            return jsonNode.asBoolean();
        }
        return matches(jsonNode, cloudEventDescriptor.data());
    }

    private boolean matchesDataschema(
        EventDataschema eventDataschema,
        CloudEventDescriptor cloudEventDescriptor,
        JsonPointer jsonPointer,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventDataschema == null) {
            return true;
        }
        var expression = eventDataschema.getExpressionDataSchema();
        if (expression != null) {
            return smartExpressions.asBoolean(
                jsonPointer,
                expression,
                cloudEventDescriptor.dataschema(),
                expressionScope
            );
        }
        return uris
            .uri(jsonPointer, eventDataschema.getLiteralDataSchema(), input)
            .equals(cloudEventDescriptor.dataschema());
    }

    private boolean matchesEventFilterCorrelate(
        EventFilterCorrelate eventFilterCorrelate,
        CloudEventDescriptor cloudEventDescriptor,
        JsonPointer jsonPointer,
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
                    jsonPointer.appendProperty(entry.getKey()),
                    input,
                    expressionScope
                )
            );
    }

    private boolean matchesEventProperties(
        EventProperties eventProperties,
        CloudEventDescriptor cloudEventDescriptor,
        JsonPointer jsonPointer,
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
                jsonPointer.appendProperty("source"),
                input,
                expressionScope
            ) &&
            matches(eventProperties.getType(), cloudEventDescriptor.type()) &&
            matchesTime(
                eventProperties.getTime(),
                cloudEventDescriptor,
                jsonPointer.appendProperty("time"),
                expressionScope
            ) &&
            matches(eventProperties.getSubject(), cloudEventDescriptor.subject()) &&
            matches(eventProperties.getDatacontenttype(), cloudEventDescriptor.datacontenttype()) &&
            matchesDataschema(
                eventProperties.getDataschema(),
                cloudEventDescriptor,
                jsonPointer.appendProperty("dataschema"),
                input,
                expressionScope
            ) &&
            matchesData(
                eventProperties.getData(),
                cloudEventDescriptor,
                jsonPointer.appendProperty("data"),
                expressionScope
            )
        ); // todo additional properties
    }

    private boolean matchesSource(
        EventSource eventSource,
        CloudEventDescriptor cloudEventDescriptor,
        JsonPointer jsonPointer,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventSource == null) {
            return true;
        }
        var expression = eventSource.getRuntimeExpression();
        if (expression != null) {
            return smartExpressions.asBoolean(
                jsonPointer,
                expression,
                cloudEventDescriptor.source(),
                expressionScope
            );
        }
        return uris
            .uri(jsonPointer, eventSource.getUriTemplate(), input)
            .equals(cloudEventDescriptor.source());
    }

    private boolean matchesTime(
        EventTime eventTime,
        CloudEventDescriptor cloudEventDescriptor,
        JsonPointer jsonPointer,
        ExpressionScope expressionScope
    ) {
        if (eventTime == null) {
            return true;
        }
        var expression = eventTime.getRuntimeExpression();
        if (expression != null) {
            return smartExpressions.asBoolean(
                jsonPointer,
                expression,
                cloudEventDescriptor.time(),
                expressionScope
            );
        }
        return eventTime.getLiteralTime().toInstant().equals(cloudEventDescriptor.time());
    }
}
