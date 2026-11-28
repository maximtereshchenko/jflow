package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;

public record NotStartedTaskDescriptor(
    String name,
    //TODO String reference,
    //TODO JsonNode definition,
    JsonNode input
) {}
