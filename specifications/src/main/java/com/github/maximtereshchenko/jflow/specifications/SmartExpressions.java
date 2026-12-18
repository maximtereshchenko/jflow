package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.types.Errors;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

final class SmartExpressions implements ExpressionsActivity {

    private final ExpressionsActivity original;
    private final ApplicationFailures applicationFailures;

    SmartExpressions(ExpressionsActivity original, ApplicationFailures applicationFailures) {
        this.original = original;
        this.applicationFailures = applicationFailures;
    }

    @Override
    public JsonNode evaluated(
        ReferencedDescriptor referencedDescriptor,
        Object object,
        Object input,
        ExpressionScope expressionScope
    ) {
        return original.evaluated(referencedDescriptor, object, input, expressionScope);
    }

    boolean asBoolean(
        ReferencedDescriptor referencedDescriptor,
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(referencedDescriptor, expression, input, expressionScope);
        if (!jsonNode.isBoolean()) {
            throw applicationFailure(referencedDescriptor, "non-boolean", expression, jsonNode);
        }
        return jsonNode.asBoolean();
    }

    List<JsonNode> asList(
        ReferencedDescriptor referencedDescriptor,
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(referencedDescriptor, expression, input, expressionScope);
        if (!jsonNode.isArray()) {
            throw applicationFailure(referencedDescriptor, "non-array", expression, jsonNode);
        }
        var list = new ArrayList<JsonNode>();
        for (var item : jsonNode) {
            list.add(item);
        }
        return list;
    }

    Map<String, String> asMap(
        ReferencedDescriptor referencedDescriptor,
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(referencedDescriptor, expression, input, expressionScope);
        if (!jsonNode.isObject()) {
            throw nonObjectFailure(referencedDescriptor, expression, jsonNode);
        }
        var map = new HashMap<String, String>();
        for (var entry : jsonNode.properties()) {
            var value = entry.getValue();
            if (!value.isTextual()) {
                throw nonObjectFailure(referencedDescriptor, expression, jsonNode);
            }
            map.put(entry.getKey(), value.asText());
        }
        return map;
    }

    String asString(
        ReferencedDescriptor referencedDescriptor,
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        var jsonNode = evaluated(referencedDescriptor, expression, input, expressionScope);
        if (!jsonNode.isTextual()) {
            throw applicationFailure(referencedDescriptor, "non-string", expression, jsonNode);
        }
        return jsonNode.asText();
    }

    private ApplicationFailure applicationFailure(
        ReferencedDescriptor referencedDescriptor,
        String result,
        String expression,
        JsonNode jsonNode
    ) {
        return applicationFailures.applicationFailure(
            new ErrorDescriptor(
                Errors.VALIDATION,
                referencedDescriptor,
                "Invalid expression result",
                "Expression '%s' evaluated to %s:%n%s".formatted(
                    expression,
                    result,
                    jsonNode.toPrettyString()
                )
            )
        );
    }

    private ApplicationFailure nonObjectFailure(
        ReferencedDescriptor referencedDescriptor,
        String expression,
        JsonNode jsonNode
    ) {
        return applicationFailure(referencedDescriptor, "non-object", expression, jsonNode);
    }
}
