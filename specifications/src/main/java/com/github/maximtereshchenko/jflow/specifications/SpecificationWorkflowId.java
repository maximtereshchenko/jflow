package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.Document;

public record SpecificationWorkflowId(String namespace, String name, String version) {
    SpecificationWorkflowId(Document document) {
        this(document.getNamespace(), document.getName(), document.getVersion());
    }
}
