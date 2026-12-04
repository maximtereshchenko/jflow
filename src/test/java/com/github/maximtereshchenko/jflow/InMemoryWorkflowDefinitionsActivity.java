package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.Workflow;
import io.temporal.activity.Activity;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

final class InMemoryWorkflowDefinitionsActivity
    implements WorkflowDefinitionActivity
{

    private final Map<String, Set<Workflow>> workflowDefinitions;
    private final ObjectMapper objectMapper;

    InMemoryWorkflowDefinitionsActivity(ObjectMapper objectMapper) {
        this.workflowDefinitions = new ConcurrentHashMap<>();
        this.objectMapper = objectMapper;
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

    void register(String taskQueue, Workflow workflow) {
        workflowDefinitions
            .computeIfAbsent(taskQueue, _ -> new CopyOnWriteArraySet<>())
            .add(workflow);
    }

    @Override
    public JsonNode workflowDefinition(
        String namespace,
        String name,
        String version
    ) {
        return workflowDefinitions
            .get(
                Activity.getExecutionContext().getInfo().getActivityTaskQueue()
            )
            .stream()
            .filter(workflow -> equals(workflow, namespace, name, version))
            .<JsonNode>map(objectMapper::valueToTree)
            .findAny()
            .orElseThrow();
    }
}
