package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import io.serverlessworkflow.api.types.Export;
import io.serverlessworkflow.api.types.Input;
import io.serverlessworkflow.api.types.Output;
import io.serverlessworkflow.api.types.SchemaUnion;
import io.serverlessworkflow.types.Errors;

final class Validation {

    private final ApplicationFailures applicationFailures;
    private final ObjectMapper objectMapper;

    Validation(ApplicationFailures applicationFailures, ObjectMapper objectMapper) {
        this.applicationFailures = applicationFailures;
        this.objectMapper = objectMapper;
    }

    void validate(
        ReferencedDescriptor referencedDescriptor,
        Export exportDefinition,
        JsonNode context
    ) {
        if (exportDefinition == null) {
            return;
        }
        validate(referencedDescriptor, "Context", exportDefinition.getSchema(), context);
    }

    void validate(ReferencedDescriptor referencedDescriptor, Input inputDefinition) {
        if (inputDefinition == null) {
            return;
        }
        validate(
            referencedDescriptor,
            "Input",
            inputDefinition.getSchema(),
            referencedDescriptor.input()
        );
    }

    void validate(
        ReferencedDescriptor referencedDescriptor,
        Output outputDefinition,
        JsonNode output
    ) {
        if (outputDefinition == null) {
            return;
        }
        validate(referencedDescriptor, "Output", outputDefinition.getSchema(), output);
    }

    private void validate(
        ReferencedDescriptor referencedDescriptor,
        String name,
        SchemaUnion schemaUnion,
        JsonNode value
    ) {
        if (schemaUnion == null) {
            return;
        }
        var schemaInline = schemaUnion.getSchemaInline();
        if (schemaInline == null) {
            return;
        }
        var errors = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)
            .getSchema(objectMapper.valueToTree(schemaInline.getDocument()))
            .validate(value);
        if (!errors.isEmpty()) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.VALIDATION,
                    referencedDescriptor,
                    "Invalid value",
                    "%s is not compliant with schema:%n%s%n%s".formatted(
                        name,
                        value.toPrettyString(),
                        errors
                    )
                )
            );
        }
    }
}
