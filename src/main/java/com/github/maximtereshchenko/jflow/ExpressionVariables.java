package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.HashMap;
import java.util.Map;
import net.thisptr.jackson.jq.Scope;

public record ExpressionVariables(
    JsonNode workflowInput,
    JsonNode context,
    JsonNode rawTaskInput,
    JsonNode taskInput,
    Map<String, JsonNode> extra
) {
    ExpressionVariables(JsonNode workflowInput) {
        this(
            workflowInput,
            workflowInput,
            workflowInput,
            workflowInput,
            Map.of()
        );
    }

    ExpressionVariables withRawTaskInput(JsonNode rawTaskInput) {
        return new ExpressionVariables(
            workflowInput,
            context,
            rawTaskInput,
            taskInput,
            extra
        );
    }

    ExpressionVariables withTaskInput(JsonNode taskInput) {
        return new ExpressionVariables(
            workflowInput,
            context,
            rawTaskInput,
            taskInput,
            extra
        );
    }

    ExpressionVariables with(WorkflowOutput workflowOutput) {
        return new ExpressionVariables(
            workflowInput,
            workflowOutput.context(),
            workflowOutput.taskInput(),
            workflowOutput.taskInput(),
            extra
        );
    }

    ExpressionVariables with(Map<String, JsonNode> extra) {
        var copy = new HashMap<>(this.extra);
        copy.putAll(extra);
        return new ExpressionVariables(
            workflowInput,
            context,
            rawTaskInput,
            taskInput,
            copy
        );
    }

    WorkflowOutput workflowOutput() {
        return new WorkflowOutput(context, taskInput);
    }

    Scope scope(Scope parent) {
        var scope = Scope.newChildScope(parent);
        scope.setValue("workflow", input(workflowInput));
        scope.setValue("context", context);
        scope.setValue("task", input(rawTaskInput));
        scope.setValue("input", taskInput);
        for (var entry : extra.entrySet()) {
            scope.setValue(entry.getKey(), entry.getValue());
        }
        return scope;
    }

    private ObjectNode input(JsonNode input) {
        return new ObjectNode(null, Map.of("input", input));
    }
}
