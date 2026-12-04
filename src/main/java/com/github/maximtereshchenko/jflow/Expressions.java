package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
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

    Expressions(
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper
    ) {
        this.applicationFailures = applicationFailures;
        this.objectMapper = objectMapper;
        this.pattern = Pattern.compile("^\\s*\\$\\{(?<expression>.+)}\\s*$");
    }

    @Override
    public JsonNode evaluated(
        JsonPointer jsonPointer,
        Object object,
        Object input,
        ExpressionScope expressionScope
    ) {
        return evaluated(
            jsonPointer,
            objectMapper.valueToTree(object),
            input,
            expressionScope
        );
    }

    private JsonNode evaluated(
        JsonPointer jsonPointer,
        JsonNode jsonNode,
        Object input,
        ExpressionScope expressionScope
    ) {
        if (jsonNode.isObject()) {
            return evaluatedObject(
                jsonPointer,
                jsonNode,
                input,
                expressionScope
            );
        }
        if (jsonNode.isArray()) {
            return evaluatedArray(
                jsonPointer,
                jsonNode,
                input,
                expressionScope
            );
        }
        if (!jsonNode.isTextual()) {
            return jsonNode;
        }
        return evaluated(
            jsonPointer,
            jsonNode.asText(),
            input,
            expressionScope
        );
    }

    private JsonNode evaluated(
        JsonPointer jsonPointer,
        String value,
        Object input,
        ExpressionScope expressionScope
    ) {
        var matcher = pattern.matcher(value);
        if (!matcher.find()) {
            return objectMapper.valueToTree(value);
        }
        var expression = matcher.group("expression");
        var values = values(jsonPointer, expression, input, expressionScope);
        if (values.isEmpty()) {
            return NullNode.getInstance();
        }
        if (values.size() == 1) {
            return values.getFirst();
        }
        return objectMapper.valueToTree(values);
    }

    private List<JsonNode> values(
        JsonPointer jsonPointer,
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
                    jsonPointer,
                    "Invalid expression",
                    "Could not evaluate expression '%s'".formatted(expression)
                ),
                e
            );
        }
    }

    private Scope scope(ExpressionScope expressionScope) {
        var scope = Scope.newEmptyScope();
        BuiltinFunctionLoader.getInstance().loadFunctions(
            Versions.JQ_1_7,
            scope
        );
        for (var entry : expressionScope.value().entrySet()) {
            scope.setValue(
                entry.getKey(),
                objectMapper.<JsonNode>valueToTree(entry.getValue())
            );
        }
        return scope;
    }

    private JsonNode evaluatedObject(
        JsonPointer jsonPointer,
        JsonNode objectNode,
        Object input,
        ExpressionScope expressionScope
    ) {
        var copy = objectNode.deepCopy();
        for (var property : copy.properties()) {
            property.setValue(
                evaluated(
                    jsonPointer.appendProperty(property.getKey()),
                    property.getValue(),
                    input,
                    expressionScope
                )
            );
        }
        return copy;
    }

    private JsonNode evaluatedArray(
        JsonPointer jsonPointer,
        JsonNode arrayNode,
        Object input,
        ExpressionScope expressionScope
    ) {
        var values = new ArrayList<JsonNode>();
        for (var i = 0; i < arrayNode.size(); i++) {
            values.add(
                evaluated(
                    jsonPointer.appendIndex(i),
                    arrayNode.get(i),
                    input,
                    expressionScope
                )
            );
        }
        return objectMapper.valueToTree(values);
    }
}
