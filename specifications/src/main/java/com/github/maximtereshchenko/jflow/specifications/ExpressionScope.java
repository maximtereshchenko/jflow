package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashMap;
import java.util.Map;

public record ExpressionScope(Map<String, Object> value) {
    ExpressionScope() {
        this(Map.of());
    }

    ExpressionScope with(StartedTaskDescriptor startedTaskDescriptor) {
        return withTask(startedTaskDescriptor);
    }

    ExpressionScope with(CompletedTaskDescriptor completedTaskDescriptor) {
        return withTask(completedTaskDescriptor);
    }

    ExpressionScope with(WorkflowDescriptor workflowDescriptor) {
        return with("workflow", workflowDescriptor);
    }

    ExpressionScope withInput(JsonNode input) {
        return with("input", input);
    }

    ExpressionScope withOutput(JsonNode input) {
        return with("output", input);
    }

    ExpressionScope withContext(JsonNode context) {
        return with("context", context);
    }

    ExpressionScope withSecrets(Map<String, JsonNode> secrets) {
        return with("secrets", secrets);
    }

    ExpressionScope with(String name, Object variable) {
        var copy = new HashMap<>(value);
        copy.put(name, variable);
        return new ExpressionScope(copy);
    }

    private ExpressionScope withTask(Object taskDescriptor) {
        return with("task", taskDescriptor);
    }
}
