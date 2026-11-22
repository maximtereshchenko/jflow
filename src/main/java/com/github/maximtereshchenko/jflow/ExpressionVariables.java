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

    ExpressionVariables with(JsonNode taskInput) {
        return new ExpressionVariables(
            workflowInput,
            context,
            taskInput,
            taskInput
        );
    }

    ExpressionVariables with(WorkflowOutput workflowOutput) {
        return new ExpressionVariables(
            workflowInput,
            workflowOutput.context(),
            workflowOutput.taskInput(),
            workflowOutput.taskInput()
        );
    }

    WorkflowOutput workflowOutput() {
        return new WorkflowOutput(context, taskInput);
    }
}
