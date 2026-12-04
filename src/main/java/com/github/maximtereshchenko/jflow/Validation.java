package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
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

    Validation(
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper
    ) {
        this.applicationFailures = applicationFailures;
        this.objectMapper = objectMapper;
    }

    void validate(
        JsonPointer jsonPointer,
        Input inputDefinition,
        JsonNode input
    ) {
        if (inputDefinition == null) {
            return;
        }
        validate(jsonPointer, "Input", inputDefinition.getSchema(), input);
    }

    void validate(
        JsonPointer jsonPointer,
        Output outputDefinition,
        JsonNode output
    ) {
        if (outputDefinition == null) {
            return;
        }
        validate(jsonPointer, "Output", outputDefinition.getSchema(), output);
    }

    void validate(
        JsonPointer jsonPointer,
        Export exportDefinition,
        JsonNode context
    ) {
        if (exportDefinition == null) {
            return;
        }
        validate(jsonPointer, "Context", exportDefinition.getSchema(), context);
    }

    private void validate(
        JsonPointer jsonPointer,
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
        var errors = SchemaRegistry.withDefaultDialect(
            SpecificationVersion.DRAFT_2020_12
        )
            .getSchema(objectMapper.valueToTree(schemaInline.getDocument()))
            .validate(value);
        if (!errors.isEmpty()) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.VALIDATION,
                    jsonPointer,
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
