package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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
        JsonNode original,
        ExpressionVariables expressionVariables
    ) {
        if (original.isObject()) {
            return evaluatedObject(original, expressionVariables);
        }
        if (original.isArray()) {
            return evaluatedArray(original, expressionVariables);
        }
        if (!original.isTextual()) {
            return original;
        }
        return evaluated(original.asText(), expressionVariables);
    }

    JsonNode evaluated(String value, ExpressionVariables expressionVariables) {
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
                scope(expressionVariables),
                expressionVariables.taskInput(),
                values::add
            );
            return values;
        } catch (IOException e) {
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Could not execute expression '%s'".formatted(expression),
                "https://open-workflow-specification.org/spec/1.0.0/errors/expression",
                e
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

    private Scope scope(ExpressionVariables expressionVariables) {
        var scope = Scope.newChildScope(root);
        scope.setValue("workflow", input(expressionVariables.workflowInput()));
        scope.setValue("context", expressionVariables.context());
        scope.setValue("task", input(expressionVariables.rawTaskInput()));
        scope.setValue("input", expressionVariables.taskInput());
        return scope;
    }

    private ObjectNode input(JsonNode input) {
        return new ObjectNode(null, Map.of("input", input));
    }
}
