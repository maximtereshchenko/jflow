package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.CallFunction;
import io.serverlessworkflow.api.types.FunctionArguments;
import io.temporal.workflow.Workflow;

public final class DefaultCallFunctionWorkflow implements CallFunctionWorkflow {

    private final ObjectMapper objectMapper;
    private final SmartExpressions smartExpressions;

    public DefaultCallFunctionWorkflow() {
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
        return Workflow.newChildWorkflowStub(TaskBaseWorkflow.class).executionResult(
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
