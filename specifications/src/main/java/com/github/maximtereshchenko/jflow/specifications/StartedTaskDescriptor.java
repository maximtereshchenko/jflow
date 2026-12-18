package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;

public record StartedTaskDescriptor(
    String name,
    JsonPointer reference,
    JsonNode definition,
    JsonNode input,
    DateTimeDescriptor startedAt
) implements ReferencedDescriptor {
    StartedTaskDescriptor(
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        long epochMilliseconds
    ) {
        this(
            notStartedTaskDescriptor.name(),
            notStartedTaskDescriptor.reference(),
            notStartedTaskDescriptor.definition(),
            notStartedTaskDescriptor.input(),
            new DateTimeDescriptor(epochMilliseconds)
        );
    }
}
