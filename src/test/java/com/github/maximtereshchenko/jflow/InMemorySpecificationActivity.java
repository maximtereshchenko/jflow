package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.Workflow;
import io.temporal.activity.Activity;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

final class InMemorySpecificationActivity implements SpecificationActivity {

    private final Map<String, Set<Workflow>> workflows =
        new ConcurrentHashMap<>();

    @Override
    public Workflow specification(
        String namespace,
        String name,
        String version
    ) {
        return workflows
            .get(
                Activity.getExecutionContext().getInfo().getActivityTaskQueue()
            )
            .stream()
            .filter(workflow -> equals(workflow, namespace, name, version))
            .findAny()
            .orElseThrow();
    }

    void register(String taskQueue, Workflow workflow) {
        workflows
            .computeIfAbsent(taskQueue, _ -> new CopyOnWriteArraySet<>())
            .add(workflow);
    }

    void clear() {
        workflows.clear();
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
