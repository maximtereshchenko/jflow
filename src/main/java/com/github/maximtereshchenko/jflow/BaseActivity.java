package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.TaskBase;
import io.temporal.failure.ApplicationFailure;

abstract class BaseActivity<T extends TaskBase> {

    private final Class<T> type;
    private final SmartExpressions smartExpressions;
    private final Transformation transformation;
    private final Validation validation;
    private final ObjectMapper objectMapper;
    private final StartedTimestampSource startedTimestampSource;

    BaseActivity(
        Class<T> type,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        ObjectMapper objectMapper,
        StartedTimestampSource startedTimestampSource
    ) {
        this.type = type;
        this.smartExpressions = smartExpressions;
        this.transformation = transformation;
        this.validation = validation;
        this.objectMapper = objectMapper;
        this.startedTimestampSource = startedTimestampSource;
    }

    public final ExecutionResult executionResult(
        JsonNode context,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var startedTaskDescriptor = new StartedTaskDescriptor(
            notStartedTaskDescriptor,
            startedTimestampSource.epochMilliseconds()
        );
        return executionResultWithTimeout(
            context,
            taskDefinition(startedTaskDescriptor),
            startedTaskDescriptor,
            expressionScope.with(startedTaskDescriptor)
        );
    }

    final ExecutionResult executionResult(
        JsonNode context,
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var taskScope = expressionScope;
        if (!enabled(taskDefinition, startedTaskDescriptor, taskScope)) {
            return new ExecutionResult(context, startedTaskDescriptor.input());
        }
        validation.validate(
            taskDefinition.getInput(),
            startedTaskDescriptor.input()
        );
        var transformedInput = transformation.transformed(
            taskDefinition.getInput(),
            startedTaskDescriptor.input(),
            taskScope
        );
        taskScope = taskScope.withInput(transformedInput);
        var executionResult = executionResult(
            context,
            taskDefinition,
            startedTaskDescriptor,
            transformedInput,
            taskScope
        );
        taskScope = taskScope.with(
            new CompletedTaskDescriptor(
                startedTaskDescriptor,
                executionResult.output()
            )
        );
        var transformedOutput = transformation.transformed(
            taskDefinition.getOutput(),
            executionResult.output(),
            taskScope
        );
        validation.validate(taskDefinition.getOutput(), transformedOutput);
        var transformedContext = transformation
            .transformed(
                taskDefinition.getExport(),
                transformedOutput,
                taskScope.withOutput(transformedOutput)
            )
            .orElse(executionResult.context());
        validation.validate(taskDefinition.getExport(), transformedContext);
        return new ExecutionResult(transformedContext, transformedOutput);
    }

    abstract ExecutionResult executionResultWithTimeout(
        JsonNode context,
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        ExpressionScope expressionScope
    );

    abstract ExecutionResult executionResult(
        JsonNode context,
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    );

    private T taskDefinition(StartedTaskDescriptor startedTaskDescriptor) {
        try {
            return objectMapper.treeToValue(
                startedTaskDescriptor.definition(),
                type
            );
        } catch (JsonProcessingException e) {
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Could not read task definition of type '%s':%n%s".formatted(
                    type,
                    startedTaskDescriptor.definition().toPrettyString()
                ),
                ErrorCode.RUNTIME,
                e
            );
        }
    }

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
}
