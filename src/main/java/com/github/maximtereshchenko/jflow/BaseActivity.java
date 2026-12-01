package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import io.serverlessworkflow.api.types.*;
import io.temporal.failure.ApplicationFailure;
import java.util.Optional;

abstract class BaseActivity<T extends TaskBase> {

    private final SmartExpressions smartExpressions;
    private final ObjectMapper objectMapper;
    private final StartedTimestampSource startedTimestampSource;

    BaseActivity(
        SmartExpressions smartExpressions,
        ObjectMapper objectMapper,
        StartedTimestampSource startedTimestampSource
    ) {
        this.smartExpressions = smartExpressions;
        this.objectMapper = objectMapper;
        this.startedTimestampSource = startedTimestampSource;
    }

    final ExecutionResult executionResultWithoutTimeout(
        JsonNode context,
        T taskDefinition,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var startedTaskDescriptor = new StartedTaskDescriptor(
            notStartedTaskDescriptor,
            startedTimestampSource.epochMilliseconds()
        );
        var taskScope = expressionScope.with(startedTaskDescriptor);
        if (!enabled(taskDefinition, startedTaskDescriptor, taskScope)) {
            return new ExecutionResult(context, startedTaskDescriptor.input());
        }
        validate(taskDefinition.getInput(), startedTaskDescriptor);
        var transformedInput = transformed(
            taskDefinition.getInput(),
            startedTaskDescriptor,
            taskScope
        );
        taskScope = taskScope.withInput(transformedInput);
        var executionResult = executionResult(
            context,
            taskDefinition,
            transformedInput,
            taskScope
        );
        taskScope = taskScope.with(
            new CompletedTaskDescriptor(
                startedTaskDescriptor,
                executionResult.output()
            )
        );
        var transformedOutput = transformed(
            taskDefinition.getOutput(),
            executionResult.output(),
            taskScope
        );
        validate(taskDefinition.getOutput(), transformedOutput);
        var transformedContext = transformed(
            taskDefinition.getExport(),
            transformedOutput,
            taskScope.withOutput(transformedOutput)
        ).orElse(executionResult.context());
        validate(taskDefinition.getExport(), transformedContext);
        return new ExecutionResult(transformedContext, transformedOutput);
    }

    abstract ExecutionResult executionResult(
        JsonNode context,
        T taskDefinition,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    );

    abstract ExecutionResult executionResult(
        JsonNode context,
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
        Input inputDefinition,
        StartedTaskDescriptor startedTaskDescriptor
    ) {
        if (inputDefinition == null) {
            return;
        }
        validate(
            "Input",
            inputDefinition.getSchema(),
            startedTaskDescriptor.input()
        );
    }

    private void validate(Output outputDefinition, JsonNode output) {
        if (outputDefinition == null) {
            return;
        }
        validate("Output", outputDefinition.getSchema(), output);
    }

    private void validate(Export exportDefinition, JsonNode context) {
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

    private Optional<JsonNode> transformed(
        Export export,
        JsonNode transformedOutput,
        ExpressionScope expressionScope
    ) {
        if (export == null) {
            return Optional.empty();
        }
        var as = export.getAs();
        if (as == null) {
            return Optional.empty();
        }
        return Optional.of(
            smartExpressions.evaluated(
                as.get(),
                transformedOutput,
                expressionScope
            )
        );
    }
}
