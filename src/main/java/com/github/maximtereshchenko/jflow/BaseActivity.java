package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import io.serverlessworkflow.api.types.Input;
import io.serverlessworkflow.api.types.Output;
import io.serverlessworkflow.api.types.SchemaInline;
import io.serverlessworkflow.api.types.TaskBase;
import io.temporal.failure.ApplicationFailure;

abstract class BaseActivity<T extends TaskBase> {

    private final SmartExpressions smartExpressions;
    private final ObjectMapper objectMapper;

    BaseActivity(SmartExpressions smartExpressions, ObjectMapper objectMapper) {
        this.smartExpressions = smartExpressions;
        this.objectMapper = objectMapper;
    }

    public final JsonNode output(
        T taskDefinition,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var startedTaskDescriptor = new StartedTaskDescriptor(
            notStartedTaskDescriptor,
            startedTimestampEpochMilliseconds()
        );
        var taskScope = expressionScope.with(startedTaskDescriptor);
        if (!enabled(taskDefinition, startedTaskDescriptor, taskScope)) {
            return startedTaskDescriptor.input();
        }
        validate(taskDefinition, startedTaskDescriptor);
        var transformedInput = transformed(
            taskDefinition.getInput(),
            startedTaskDescriptor,
            taskScope
        );
        taskScope = taskScope.withInput(transformedInput);
        var output = output(taskDefinition, transformedInput, taskScope);
        var transformedOutput = transformed(
            taskDefinition.getOutput(),
            output,
            taskScope.with(
                new CompletedTaskDescriptor(startedTaskDescriptor, output)
            )
        );
        validate(taskDefinition, transformedOutput);
        return transformedOutput;
    }

    abstract long startedTimestampEpochMilliseconds();

    abstract JsonNode output(
        T taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    );

    private boolean enabled(
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var expression = taskDefinition.getIf();
        if (expression == null) {
            return true;
        }
        return smartExpressions.asBoolean(
            expression,
            startedTaskDescriptor.input(),
            expressionScope
        );
    }

    private void validate(
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor
    ) {
        var input = taskDefinition.getInput();
        if (input == null) {
            return;
        }
        var schema = input.getSchema();
        if (schema == null) {
            return;
        }
        var schemaInline = schema.getSchemaInline();
        if (schemaInline == null) {
            return;
        }
        validate("Input", schemaInline, startedTaskDescriptor.input());
    }

    private void validate(T taskDefinition, JsonNode output) {
        var outputDefinition = taskDefinition.getOutput();
        if (outputDefinition == null) {
            return;
        }
        var schema = outputDefinition.getSchema();
        if (schema == null) {
            return;
        }
        var schemaInline = schema.getSchemaInline();
        if (schemaInline == null) {
            return;
        }
        validate("Output", schemaInline, output);
    }

    private void validate(
        String name,
        SchemaInline schemaInline,
        JsonNode value
    ) {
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

    private JsonNode transformed(
        Input inputDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        if (inputDefinition == null) {
            return startedTaskDescriptor.input();
        }
        var from = inputDefinition.getFrom();
        if (from == null) {
            return startedTaskDescriptor.input();
        }
        return smartExpressions.evaluated(
            from.get(),
            startedTaskDescriptor.input(),
            expressionScope
        );
    }

    private JsonNode transformed(
        Output outputDefinition,
        JsonNode output,
        ExpressionScope expressionScope
    ) {
        if (outputDefinition == null) {
            return output;
        }
        var as = outputDefinition.getAs();
        if (as == null) {
            return output;
        }
        return smartExpressions.evaluated(as.get(), output, expressionScope);
    }
}
