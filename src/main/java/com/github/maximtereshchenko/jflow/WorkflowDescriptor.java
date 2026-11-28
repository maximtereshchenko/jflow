package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.UUID;

public record WorkflowDescriptor(
    UUID id,
    JsonNode definition,
    JsonNode input,
    DateTimeDescriptor startedAt
) {}
