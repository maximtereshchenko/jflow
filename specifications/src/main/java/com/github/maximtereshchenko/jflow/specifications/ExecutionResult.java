package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;

public record ExecutionResult(JsonNode context, JsonNode output, FlowDirective flowDirective) {}
