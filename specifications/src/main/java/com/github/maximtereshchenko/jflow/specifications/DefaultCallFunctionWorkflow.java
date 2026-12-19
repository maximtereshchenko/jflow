package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.CallFunction;
import io.serverlessworkflow.api.types.FunctionArguments;

public final class DefaultCallFunctionWorkflow
    implements TaskExecutionStrategy<CallFunction>, CallFunctionWorkflow
{

    private final TaskExecution<CallFunction> taskExecution;
    private final TaskScheduler taskScheduler;
    private final ObjectMapper objectMapper;
    private final SmartExpressions smartExpressions;

    public DefaultCallFunctionWorkflow() {
        this.taskExecution = new TaskExecution<>(
            CallFunction.class,
            StartedTimestampSource.WORKFLOW,
            Dependencies.INSTANCE.taskTimeoutPolicy,
            this,
            Dependencies.INSTANCE.smartExpressions,
            Dependencies.INSTANCE.transformation,
            Dependencies.INSTANCE.validation,
            Dependencies.INSTANCE.flowDirectives,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.objectMapper
        );
        this.taskScheduler = Dependencies.INSTANCE.taskScheduler;
        this.objectMapper = Dependencies.INSTANCE.objectMapper;
        this.smartExpressions = Dependencies.INSTANCE.smartExpressions;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        CallFunction taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var task = reusableComponents.tasks().get(taskDefinition.getCall());
        return taskScheduler.executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            new NotStartedTaskDescriptor(
                taskDefinition.getCall(),
                startedTaskDescriptor.reference().appendProperty(taskDefinition.getCall()),
                objectMapper.valueToTree(task),
                input(startedTaskDescriptor, taskDefinition.getWith(), input, expressionScope)
            ),
            task,
            expressionScope
        );
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return taskExecution.executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            notStartedTaskDescriptor,
            expressionScope
        );
    }

    private JsonNode input(
        StartedTaskDescriptor startedTaskDescriptor,
        FunctionArguments functionArguments,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (functionArguments == null) {
            return input;
        }
        return smartExpressions.evaluated(
            startedTaskDescriptor,
            functionArguments.getAdditionalProperties(),
            input,
            expressionScope
        );
    }
}
