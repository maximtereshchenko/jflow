package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;

record BeforeExtensionInput(JsonNode input, StartedTaskDescriptor task) {}
