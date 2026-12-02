package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import io.serverlessworkflow.api.types.Export;
import io.serverlessworkflow.api.types.Input;
import io.serverlessworkflow.api.types.Output;
import io.serverlessworkflow.api.types.SchemaUnion;
import io.temporal.failure.ApplicationFailure;

final class Validation {

    private final ObjectMapper objectMapper;

    Validation(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    void validate(Input inputDefinition, JsonNode input) {
        if (inputDefinition == null) {
            return;
        }
        validate("Input", inputDefinition.getSchema(), input);
    }

    void validate(Output outputDefinition, JsonNode output) {
        if (outputDefinition == null) {
            return;
        }
        validate("Output", outputDefinition.getSchema(), output);
    }

    void validate(Export exportDefinition, JsonNode context) {
        if (exportDefinition == null) {
            return;
        }
        validate("Context", exportDefinition.getSchema(), context);
    }

    private void validate(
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
            throw ApplicationFailure.newNonRetryableFailure(
                "%s is not compliant with schema:%n%s%n%s".formatted(
                    name,
                    value.toPrettyString(),
                    errors
                ),
                ErrorCode.VALIDATION
            );
        }
    }
}
