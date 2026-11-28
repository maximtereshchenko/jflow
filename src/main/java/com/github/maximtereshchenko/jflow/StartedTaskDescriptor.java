package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;

public record StartedTaskDescriptor(
    String name,
    //TODO String reference,
    //TODO JsonNode definition,
    JsonNode input,
    DateTimeDescriptor startedAt
) {
    StartedTaskDescriptor(
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        long epochMilliseconds
    ) {
        this(
            notStartedTaskDescriptor.name(),
            notStartedTaskDescriptor.input(),
            new DateTimeDescriptor(epochMilliseconds)
        );
    }
}
