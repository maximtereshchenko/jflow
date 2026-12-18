package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;

record CompletedTaskDescriptor(
    String name,
    JsonPointer reference,
    JsonNode definition,
    JsonNode input,
    JsonNode output,
    DateTimeDescriptor startedAt
) implements ReferencedDescriptor {
    CompletedTaskDescriptor(StartedTaskDescriptor startedTaskDescriptor, JsonNode output) {
        this(
            startedTaskDescriptor.name(),
            startedTaskDescriptor.reference(),
            startedTaskDescriptor.definition(),
            startedTaskDescriptor.input(),
            output,
            startedTaskDescriptor.startedAt()
        );
    }
}
