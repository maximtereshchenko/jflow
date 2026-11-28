package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;

record CompletedTaskDescriptor(
    String name,
    //TODO String reference,
    //TODO JsonNode definition,
    JsonNode input,
    JsonNode output,
    DateTimeDescriptor startedAt
) {
    CompletedTaskDescriptor(
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode output
    ) {
        this(
            startedTaskDescriptor.name(),
            startedTaskDescriptor.input(),
            output,
            startedTaskDescriptor.startedAt()
        );
    }
}
