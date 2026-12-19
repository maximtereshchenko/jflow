package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.TaskBase;
import io.serverlessworkflow.types.Errors;

final class TaskExecution<T extends TaskBase> {

    private final Class<T> type;
    private final StartedTimestampSource startedTimestampSource;
    private final TimeoutPolicy timeoutPolicy;
    private final TaskExecutionStrategy<T> taskExecutionStrategy;
    private final SmartExpressions smartExpressions;
    private final Transformation transformation;
    private final Validation validation;
    private final FlowDirectives flowDirectives;
    private final ApplicationFailures applicationFailures;
    private final ObjectMapper objectMapper;

    TaskExecution(
        Class<T> type,
        StartedTimestampSource startedTimestampSource,
        TimeoutPolicy timeoutPolicy,
        TaskExecutionStrategy<T> taskExecutionStrategy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper
    ) {
        this.type = type;
        this.startedTimestampSource = startedTimestampSource;
        this.timeoutPolicy = timeoutPolicy;
        this.taskExecutionStrategy = taskExecutionStrategy;
        this.smartExpressions = smartExpressions;
        this.transformation = transformation;
        this.validation = validation;
        this.flowDirectives = flowDirectives;
        this.applicationFailures = applicationFailures;
        this.objectMapper = objectMapper;
    }

    ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var startedTaskDescriptor = new StartedTaskDescriptor(
            notStartedTaskDescriptor,
            startedTimestampSource.epochMilliseconds()
        );
        var taskDefinition = taskDefinition(startedTaskDescriptor);
        var taskScope = expressionScope.with(startedTaskDescriptor);
        return timeoutPolicy.execute(
            reusableComponents,
            startedTaskDescriptor,
            taskDefinition,
            taskScope,
            () ->
                executionResult(
                    context,
                    specificationWorkflowId,
                    reusableComponents,
                    taskDefinition,
                    startedTaskDescriptor,
                    taskScope
                )
        );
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
            startedTaskDescriptor,
            expression,
            startedTaskDescriptor.input(),
            expressionScope
        );
    }

    private ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var taskScope = expressionScope;
        if (!enabled(taskDefinition, startedTaskDescriptor, taskScope)) {
            return new ExecutionResult(
                context,
                startedTaskDescriptor.input(),
                FlowCommand.CONTINUE
            );
        }
        validation.validate(startedTaskDescriptor, taskDefinition.getInput());
        var transformedInput = transformation.transformed(
            startedTaskDescriptor,
            taskDefinition.getInput(),
            taskScope
        );
        taskScope = taskScope.withInput(transformedInput);
        var executionResult = taskExecutionStrategy.executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            taskDefinition,
            startedTaskDescriptor,
            transformedInput,
            taskScope
        );
        taskScope = taskScope.with(
            new CompletedTaskDescriptor(startedTaskDescriptor, executionResult.output())
        );
        var transformedOutput = transformation.transformed(
            startedTaskDescriptor,
            taskDefinition.getOutput(),
            executionResult.output(),
            taskScope
        );
        validation.validate(startedTaskDescriptor, taskDefinition.getOutput(), transformedOutput);
        var transformedContext = transformation
            .transformed(
                startedTaskDescriptor,
                taskDefinition.getExport(),
                transformedOutput,
                taskScope.withOutput(transformedOutput)
            )
            .orElse(executionResult.context());
        validation.validate(startedTaskDescriptor, taskDefinition.getExport(), transformedContext);
        return new ExecutionResult(
            transformedContext,
            transformedOutput,
            flowDirectives.propagated(executionResult.flowDirective(), taskDefinition.getThen())
        );
    }

    private T taskDefinition(StartedTaskDescriptor startedTaskDescriptor) {
        try {
            return objectMapper.treeToValue(startedTaskDescriptor.definition(), type);
        } catch (JsonProcessingException e) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.RUNTIME,
                    startedTaskDescriptor,
                    "Invalid workflow",
                    "Could not read task definition of type '%s':%n%s".formatted(
                        type,
                        startedTaskDescriptor.definition().toPrettyString()
                    )
                ),
                e
            );
        }
    }
}
