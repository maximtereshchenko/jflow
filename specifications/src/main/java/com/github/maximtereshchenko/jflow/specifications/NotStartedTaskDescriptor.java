package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;

public record NotStartedTaskDescriptor(
    String name,
    JsonPointer reference,
    JsonNode definition,
    JsonNode input
) implements ReferencedDescriptor {}
