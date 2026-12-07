package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.Workflow;
import java.util.HashSet;
import java.util.Set;

final class InMemoryWorkflowDefinitionsActivity
    implements WorkflowDefinitionActivity
{

    private final ObjectMapper objectMapper;
    private final Set<Workflow> workflowDefinitions;

    InMemoryWorkflowDefinitionsActivity(ObjectMapper objectMapper) {
        this.workflowDefinitions = new HashSet<>();
        this.objectMapper = objectMapper;
    }

    @Override
    public JsonNode workflowDefinition(
        String namespace,
        String name,
        String version
    ) {
        return workflowDefinitions
            .stream()
            .filter(workflow -> equals(workflow, namespace, name, version))
            .<JsonNode>map(objectMapper::valueToTree)
            .findAny()
            .orElseThrow();
    }

    void register(Workflow workflow) {
        workflowDefinitions.add(workflow);
    }

    private boolean equals(
        Workflow workflow,
        String namespace,
        String name,
        String version
    ) {
        var document = workflow.getDocument();
        return (
            document.getNamespace().equals(namespace) &&
            document.getName().equals(name) &&
            document.getVersion().equals(version)
        );
    }
}
