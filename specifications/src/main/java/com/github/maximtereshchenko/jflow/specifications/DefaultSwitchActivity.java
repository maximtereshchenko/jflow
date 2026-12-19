package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.SwitchTask;

final class DefaultSwitchActivity implements TaskExecutionStrategy<SwitchTask>, SwitchActivity {

    private final TaskExecution<SwitchTask> taskExecution;
    private final SmartExpressions smartExpressions;
    private final FlowDirectives flowDirectives;

    DefaultSwitchActivity(
        NoTimeoutPolicy noTimeoutPolicy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper
    ) {
        this.taskExecution = new TaskExecution<>(
            SwitchTask.class,
            StartedTimestampSource.ACTIVITY,
            noTimeoutPolicy,
            this,
            smartExpressions,
            transformation,
            validation,
            flowDirectives,
            applicationFailures,
            objectMapper
        );
        this.smartExpressions = smartExpressions;
        this.flowDirectives = flowDirectives;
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

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        SwitchTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return new ExecutionResult(
            context,
            input,
            flowDirective(startedTaskDescriptor, taskDefinition, input, expressionScope)
        );
    }

    private FlowDirective flowDirective(
        StartedTaskDescriptor startedTaskDescriptor,
        SwitchTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        FlowDirective defaultFlowDirective = FlowCommand.CONTINUE;
        for (var switchItem : taskDefinition.getSwitch()) {
            var switchCase = switchItem.getSwitchCase();
            var expression = switchCase.getWhen();
            if (expression == null) {
                defaultFlowDirective = flowDirectives.flowDirective(switchCase.getThen());
            } else if (
                smartExpressions.asBoolean(
                    startedTaskDescriptor,
                    expression,
                    input,
                    expressionScope
                )
            ) {
                return flowDirectives.flowDirective(switchCase.getThen());
            }
        }
        return defaultFlowDirective;
    }
}
