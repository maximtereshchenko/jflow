package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import net.thisptr.jackson.jq.BuiltinFunctionLoader;
import net.thisptr.jackson.jq.JsonQuery;
import net.thisptr.jackson.jq.Scope;
import net.thisptr.jackson.jq.Versions;

final class Expressions implements ExpressionsActivity {

    private final ApplicationFailures applicationFailures;
    private final ObjectMapper objectMapper;
    private final Pattern pattern;

    Expressions(ApplicationFailures applicationFailures, ObjectMapper objectMapper) {
        this.applicationFailures = applicationFailures;
        this.objectMapper = objectMapper;
        this.pattern = Pattern.compile("^\\s*\\$\\{(?<expression>.+)}\\s*$");
    }

    @Override
    public JsonNode evaluated(
        ReferencedDescriptor referencedDescriptor,
        Object object,
        Object input,
        ExpressionScope expressionScope
    ) {
        return evaluated(
            referencedDescriptor,
            objectMapper.valueToTree(object),
            input,
            expressionScope
        );
    }

    private JsonNode evaluated(
        ReferencedDescriptor referencedDescriptor,
        JsonNode jsonNode,
        Object input,
        ExpressionScope expressionScope
    ) {
        if (jsonNode.isObject()) {
            return evaluatedObject(referencedDescriptor, jsonNode, input, expressionScope);
        }
        if (jsonNode.isArray()) {
            return evaluatedArray(referencedDescriptor, jsonNode, input, expressionScope);
        }
        if (!jsonNode.isTextual()) {
            return jsonNode;
        }
        return evaluated(referencedDescriptor, jsonNode.asText(), input, expressionScope);
    }

    private JsonNode evaluated(
        ReferencedDescriptor referencedDescriptor,
        String value,
        Object input,
        ExpressionScope expressionScope
    ) {
        var matcher = pattern.matcher(value);
        if (!matcher.find()) {
            return objectMapper.valueToTree(value);
        }
        var expression = matcher.group("expression");
        var values = values(referencedDescriptor, expression, input, expressionScope);
        if (values.isEmpty()) {
            return NullNode.getInstance();
        }
        if (values.size() == 1) {
            return values.getFirst();
        }
        return objectMapper.valueToTree(values);
    }

    private JsonNode evaluatedArray(
        ReferencedDescriptor referencedDescriptor,
        JsonNode arrayNode,
        Object input,
        ExpressionScope expressionScope
    ) {
        return objectMapper.valueToTree(
            arrayNode
                .valueStream()
                .map(item -> evaluated(referencedDescriptor, item, input, expressionScope))
                .toList()
        );
    }

    private JsonNode evaluatedObject(
        ReferencedDescriptor referencedDescriptor,
        JsonNode objectNode,
        Object input,
        ExpressionScope expressionScope
    ) {
        var copy = objectNode.deepCopy();
        for (var property : copy.properties()) {
            property.setValue(
                evaluated(referencedDescriptor, property.getValue(), input, expressionScope)
            );
        }
        return copy;
    }

    private Scope scope(ExpressionScope expressionScope) {
        var scope = Scope.newEmptyScope();
        BuiltinFunctionLoader.getInstance().loadFunctions(Versions.JQ_1_7, scope);
        for (var entry : expressionScope.value().entrySet()) {
            scope.setValue(entry.getKey(), objectMapper.<JsonNode>valueToTree(entry.getValue()));
        }
        return scope;
    }

    private List<JsonNode> values(
        ReferencedDescriptor referencedDescriptor,
        String expression,
        Object input,
        ExpressionScope expressionScope
    ) {
        try {
            var values = new ArrayList<JsonNode>();
            JsonQuery.compile(expression, Versions.JQ_1_7).apply(
                scope(expressionScope),
                objectMapper.valueToTree(input),
                values::add
            );
            return values;
        } catch (IOException e) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    ErrorDescriptor.Standard.EXPRESSION,
                    referencedDescriptor,
                    "Invalid expression",
                    "Could not evaluate expression '%s'".formatted(expression)
                ),
                e
            );
        }
    }
}
