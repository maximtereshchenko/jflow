package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.TextNode;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import net.thisptr.jackson.jq.BuiltinFunctionLoader;
import net.thisptr.jackson.jq.JsonQuery;
import net.thisptr.jackson.jq.Scope;
import net.thisptr.jackson.jq.Versions;

final class Expressions implements ExpressionsActivity {

    private final ObjectMapper objectMapper;
    private final Pattern pattern;

    Expressions(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
        this.pattern = Pattern.compile("^\\s*\\$\\{(?<expression>.+)}\\s*$");
    }

    @Override
    public JsonNode evaluated(
        Object object,
        Object input,
        ExpressionScope expressionScope
    ) {
        return evaluated(
            objectMapper.valueToTree(object),
            input,
            expressionScope
        );
    }

    private JsonNode evaluated(
        JsonNode jsonNode,
        Object input,
        ExpressionScope expressionScope
    ) {
        if (jsonNode.isObject()) {
            return evaluatedObject(jsonNode, input, expressionScope);
        }
        if (jsonNode.isArray()) {
            return evaluatedArray(jsonNode, input, expressionScope);
        }
        if (!jsonNode.isTextual()) {
            return jsonNode;
        }
        return evaluated(jsonNode.asText(), input, expressionScope);
    }

    private JsonNode evaluated(
        String value,
        Object input,
        ExpressionScope expressionScope
    ) {
        var matcher = pattern.matcher(value);
        if (!matcher.find()) {
            return new TextNode(value);
        }
        var expression = matcher.group("expression");
        var values = values(expression, input, expressionScope);
        if (values.isEmpty()) {
            return NullNode.getInstance();
        }
        if (values.size() == 1) {
            return values.getFirst();
        }
        return new ArrayNode(null, values);
    }

    private List<JsonNode> values(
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
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Could not execute expression '%s'".formatted(expression),
                ErrorCode.EXPRESSION,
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
        JsonNode objectNode,
        Object input,
        ExpressionScope expressionScope
    ) {
        var copy = objectNode.deepCopy();
        for (var property : copy.properties()) {
            property.setValue(
                evaluated(property.getValue(), input, expressionScope)
            );
        }
        return copy;
    }

    private JsonNode evaluatedArray(
        JsonNode arrayNode,
        Object input,
        ExpressionScope expressionScope
    ) {
        var values = new ArrayList<JsonNode>();
        var iterator = arrayNode.elements();
        while (iterator.hasNext()) {
            values.add(evaluated(iterator.next(), input, expressionScope));
        }
        return new ArrayNode(null, values);
    }
}
