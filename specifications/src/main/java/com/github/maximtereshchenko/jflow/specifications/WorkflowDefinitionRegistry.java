package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.Workflow;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

final class WorkflowDefinitionRegistry implements WorkflowDefinitionActivity {

    private final ObjectMapper objectMapper;
    private final Map<SpecificationWorkflowId, Workflow> workflowDefinitions;

    WorkflowDefinitionRegistry(ObjectMapper objectMapper) {
        this.workflowDefinitions = new ConcurrentHashMap<>();
        this.objectMapper = objectMapper;
    }

    @Override
    public JsonNode workflowDefinition(String namespace, String name, String version) {
        return objectMapper.valueToTree(
            workflowDefinitions.get(new SpecificationWorkflowId(namespace, name, version))
        );
    }

    void add(Workflow workflow) {
        workflowDefinitions.put(new SpecificationWorkflowId(workflow.getDocument()), workflow);
    }
}
