package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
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

public final class Expressions {

    private final Pattern pattern;
    private final Scope root;

    Expressions() {
        this.pattern = Pattern.compile("^\\s*\\$\\{(?<expression>.+)}\\s*$");
        this.root = Scope.newEmptyScope();
        BuiltinFunctionLoader.getInstance().loadFunctions(
            Versions.JQ_1_7,
            root
        );
    }

    JsonNode evaluated(
        JsonNode jsonNode,
        ExpressionVariables expressionVariables
    ) {
        if (jsonNode.isObject()) {
            return evaluatedObject(jsonNode, expressionVariables);
        }
        if (jsonNode.isArray()) {
            return evaluatedArray(jsonNode, expressionVariables);
        }
        if (!jsonNode.isTextual()) {
            return jsonNode;
        }
        return evaluated(jsonNode.asText(), expressionVariables);
    }

    private JsonNode evaluated(
        String value,
        ExpressionVariables expressionVariables
    ) {
        var matcher = pattern.matcher(value);
        if (!matcher.find()) {
            return new TextNode(value);
        }
        var expression = matcher.group("expression");
        var values = values(expression, expressionVariables);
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
        ExpressionVariables expressionVariables
    ) {
        try {
            var values = new ArrayList<JsonNode>();
            JsonQuery.compile(expression, Versions.JQ_1_7).apply(
                expressionVariables.scope(root),
                expressionVariables.taskInput(),
                values::add
            );
            return values;
        } catch (IOException e) {
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Could not execute expression '%s'",
                ErrorCode.EXPRESSION,
                e,
                expression
            );
        }
    }

    private JsonNode evaluatedObject(
        JsonNode objectNode,
        ExpressionVariables expressionVariables
    ) {
        var copy = objectNode.deepCopy();
        for (var property : copy.properties()) {
            property.setValue(
                evaluated(property.getValue(), expressionVariables)
            );
        }
        return copy;
    }

    private JsonNode evaluatedArray(
        JsonNode arrayNode,
        ExpressionVariables expressionVariables
    ) {
        var values = new ArrayList<JsonNode>();
        var iterator = arrayNode.elements();
        while (iterator.hasNext()) {
            values.add(evaluated(iterator.next(), expressionVariables));
        }
        return new ArrayNode(null, values);
    }
}
