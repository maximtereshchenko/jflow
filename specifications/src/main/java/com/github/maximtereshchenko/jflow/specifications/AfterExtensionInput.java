package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;

record AfterExtensionInput(JsonNode input, JsonNode output, CompletedTaskDescriptor task) {}
