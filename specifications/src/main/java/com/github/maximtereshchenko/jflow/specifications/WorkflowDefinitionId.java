package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.Document;
import org.semver4j.Semver;

public record WorkflowDefinitionId(String namespace, String name, Semver version) {
    private static final String DELIMITER = ":";

    public WorkflowDefinitionId(Document document) {
        this(document.getNamespace(), document.getName(), document.getVersion());
    }

    public WorkflowDefinitionId(String workflowType) {
        var chunks = workflowType.split(DELIMITER);
        this(chunks[0], chunks[1], chunks[2]);
    }

    private WorkflowDefinitionId(String namespace, String name, String version) {
        this(namespace, name, new Semver(version));
    }

    @Override
    public String toString() {
        return String.join(DELIMITER, namespace, name, version.toString());
    }
}
