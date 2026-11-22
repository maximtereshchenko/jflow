package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;

public record ExpressionVariables(
    JsonNode workflowInput,
    JsonNode context,
    JsonNode rawTaskInput,
    JsonNode taskInput
) {
    ExpressionVariables(JsonNode workflowInput) {
        this(workflowInput, workflowInput, workflowInput, workflowInput);
    }

    ExpressionVariables withTaskInput(JsonNode taskInput) {
        return new ExpressionVariables(
            workflowInput,
            context,
            taskInput,
            taskInput
        );
    }
}
