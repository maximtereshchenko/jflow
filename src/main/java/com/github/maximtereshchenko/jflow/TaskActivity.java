package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.TaskBase;
import io.serverlessworkflow.types.Errors;

final class TaskActivity<T extends TaskBase> {

    private final Class<T> type;
    private final StartedTimestampSource startedTimestampSource;
    private final TimeoutPolicy timeoutPolicy;
    private final TaskExecution<T> taskExecution;
    private final SmartExpressions smartExpressions;
    private final Transformation transformation;
    private final Validation validation;
    private final FlowDirectives flowDirectives;
    private final ApplicationFailures applicationFailures;
    private final ObjectMapper objectMapper;

    TaskActivity(
        Class<T> type,
        StartedTimestampSource startedTimestampSource,
        TimeoutPolicy timeoutPolicy,
        TaskExecution<T> taskExecution,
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
        this.taskExecution = taskExecution;
        this.smartExpressions = smartExpressions;
        this.transformation = transformation;
        this.validation = validation;
        this.flowDirectives = flowDirectives;
        this.applicationFailures = applicationFailures;
        this.objectMapper = objectMapper;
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
            startedTaskDescriptor.reference().appendProperty("if"),
            expression,
            startedTaskDescriptor.input(),
            expressionScope
        );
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
            startedTaskDescriptor.reference(),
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
        var inputPointer = startedTaskDescriptor
            .reference()
            .appendProperty("input");
        validation.validate(
            inputPointer,
            taskDefinition.getInput(),
            startedTaskDescriptor.input()
        );
        var transformedInput = transformation.transformed(
            inputPointer,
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
        var outputPointer = startedTaskDescriptor
            .reference()
            .appendProperty("output");
        var transformedOutput = transformation.transformed(
            outputPointer,
            taskDefinition.getOutput(),
            executionResult.output(),
            taskScope
        );
        validation.validate(
            outputPointer,
            taskDefinition.getOutput(),
            transformedOutput
        );
        var exportPointer = startedTaskDescriptor
            .reference()
            .appendProperty("export");
        var transformedContext = transformation
            .transformed(
                exportPointer,
                taskDefinition.getExport(),
                transformedOutput,
                taskScope.withOutput(transformedOutput)
            )
            .orElse(executionResult.context());
        validation.validate(
            exportPointer,
            taskDefinition.getExport(),
            transformedContext
        );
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
        if (flowDirective != FlowCommand.CONTINUE) {
            return flowDirective;
        }
        return flowDirectives.flowDirective(task.getThen());
    }

    private T taskDefinition(StartedTaskDescriptor startedTaskDescriptor) {
        try {
            return objectMapper.treeToValue(
                startedTaskDescriptor.definition(),
                type
            );
        } catch (JsonProcessingException e) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.RUNTIME,
                    JsonPointer.empty(),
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
