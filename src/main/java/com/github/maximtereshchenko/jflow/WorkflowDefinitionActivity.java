package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.activity.ActivityInterface;

@ActivityInterface
public interface WorkflowDefinitionActivity {
    JsonNode workflowDefinition(String namespace, String name, String version);
}
