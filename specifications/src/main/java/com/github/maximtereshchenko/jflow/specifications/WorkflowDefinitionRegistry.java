package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.Workflow;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

final class WorkflowDefinitionRegistry implements WorkflowDefinitionActivity {

    private final ObjectMapper objectMapper;
    private final Map<WorkflowDefinitionId, Workflow> workflowDefinitions;

    WorkflowDefinitionRegistry(ObjectMapper objectMapper) {
        this.workflowDefinitions = new ConcurrentHashMap<>();
        this.objectMapper = objectMapper;
    }

    @Override
    public JsonNode workflowDefinition(WorkflowDefinitionId workflowDefinitionId) {
        return objectMapper.valueToTree(workflowDefinitions.get(workflowDefinitionId));
    }

    void add(Workflow workflow) {
        workflowDefinitions.put(new WorkflowDefinitionId(workflow.getDocument()), workflow);
    }
}
