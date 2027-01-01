package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.Workflow;
import java.util.Comparator;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

final class DefaultWorkflowDefinitionActivity implements WorkflowDefinitionActivity {

    private final ObjectMapper objectMapper;
    private final Map<WorkflowDefinitionId, Workflow> workflowDefinitions;

    DefaultWorkflowDefinitionActivity(ObjectMapper objectMapper) {
        this.workflowDefinitions = new ConcurrentHashMap<>();
        this.objectMapper = objectMapper;
    }

    @Override
    public Optional<WorkflowDefinitionId> latest(String namespace, String name) {
        return workflowDefinitions
            .keySet()
            .stream()
            .filter(workflowDefinitionId -> workflowDefinitionId.namespace().equals(namespace))
            .filter(workflowDefinitionId -> workflowDefinitionId.name().equals(name))
            .max(Comparator.comparing(WorkflowDefinitionId::version));
    }

    @Override
    public JsonNode workflowDefinition(WorkflowDefinitionId workflowDefinitionId) {
        return objectMapper.valueToTree(workflowDefinitions.get(workflowDefinitionId));
    }

    void add(Workflow workflow) {
        workflowDefinitions.put(new WorkflowDefinitionId(workflow.getDocument()), workflow);
    }
}
