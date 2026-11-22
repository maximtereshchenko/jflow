package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.Workflow;
import java.util.HashSet;
import java.util.Set;

final class InMemorySpecificationActivity implements SpecificationActivity {

    private final Set<Workflow> workflows = new HashSet<>();

    @Override
    public Workflow specification(
        String namespace,
        String name,
        String version
    ) {
        return workflows
            .stream()
            .filter(workflow -> equals(workflow, namespace, name, version))
            .findAny()
            .orElseThrow();
    }

    void register(Workflow workflow) {
        workflows.add(workflow);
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
