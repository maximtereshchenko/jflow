package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.activity.ActivityInterface;
import java.util.Optional;

@ActivityInterface
public interface WorkflowDefinitionActivity {
    Optional<WorkflowDefinitionId> latest(String namespace, String name);

    JsonNode workflowDefinition(WorkflowDefinitionId workflowDefinitionId);
}
