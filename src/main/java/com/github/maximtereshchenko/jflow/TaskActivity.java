package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.TaskBase;
import io.temporal.failure.ApplicationFailure;

final class TaskActivity<T extends TaskBase> {

    private final Class<T> type;
    private final StartedTimestampSource startedTimestampSource;
    private final TimeoutPolicy timeoutPolicy;
    private final TaskExecution<T> taskExecution;
    private final SmartExpressions smartExpressions;
    private final Transformation transformation;
    private final Validation validation;
    private final ObjectMapper objectMapper;

    TaskActivity(
        Class<T> type,
        StartedTimestampSource startedTimestampSource,
        TimeoutPolicy timeoutPolicy,
        TaskExecution<T> taskExecution,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        ObjectMapper objectMapper
    ) {
        this.type = type;
        this.startedTimestampSource = startedTimestampSource;
        this.timeoutPolicy = timeoutPolicy;
        this.taskExecution = taskExecution;
        this.smartExpressions = smartExpressions;
        this.transformation = transformation;
        this.validation = validation;
        this.objectMapper = objectMapper;
    }

    ExecutionResult executionResult(
        JsonNode context,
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
            taskDefinition,
            startedTaskDescriptor.input(),
            taskScope,
            () ->
                executionResult(
                    context,
                    taskDefinition,
                    startedTaskDescriptor,
                    taskScope
                )
        );
    }

    private ExecutionResult executionResult(
        JsonNode context,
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
        var executionResult = taskExecution.executionResult(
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
        return new ExecutionResult(
            transformedContext,
            transformedOutput,
            flowDirective(executionResult.flowDirective(), taskDefinition)
        );
    }

    private FlowDirective flowDirective(
        FlowDirective flowDirective,
        TaskBase task
    ) {
        if (flowDirective == FlowCommand.END) {
            return flowDirective;
        }
        var then = task.getThen();
        if (then == null) {
            return FlowCommand.CONTINUE;
        }
        var taskName = then.getString();
        if (taskName != null) {
            return new TaskNameDirective(taskName);
        }
        return switch (then.getFlowDirectiveEnum()) {
            case CONTINUE -> FlowCommand.CONTINUE;
            case EXIT -> FlowCommand.EXIT;
            case END -> FlowCommand.END;
        };
    }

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
