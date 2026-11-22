package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;

public record WorkflowOutput(JsonNode context, JsonNode taskInput) {}
