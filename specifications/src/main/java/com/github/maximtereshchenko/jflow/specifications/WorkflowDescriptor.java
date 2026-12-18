package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.UUID;

public record WorkflowDescriptor(
    UUID id,
    JsonNode definition,
    JsonNode input,
    DateTimeDescriptor startedAt
) implements ReferencedDescriptor {
    @Override
    public JsonPointer reference() {
        return JsonPointer.empty();
    }
}
