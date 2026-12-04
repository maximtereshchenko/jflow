package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.SwitchTask;

final class DefaultSwitchActivity
    implements TaskExecution<SwitchTask>, SwitchActivity
{

    private final TaskActivity<SwitchTask> activity;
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
        this.activity = new TaskActivity<>(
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
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return activity.executionResult(
            context,
            notStartedTaskDescriptor,
            expressionScope
        );
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SwitchTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return new ExecutionResult(
            context,
            input,
            flowDirective(
                startedTaskDescriptor.reference(),
                taskDefinition,
                input,
                expressionScope
            )
        );
    }

    private FlowDirective flowDirective(
        JsonPointer jsonPointer,
        SwitchTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        FlowDirective defaultFlowDirective = FlowCommand.CONTINUE;
        for (var switchItem : taskDefinition.getSwitch()) {
            var switchCase = switchItem.getSwitchCase();
            var expression = switchCase.getWhen();
            if (expression == null) {
                defaultFlowDirective = flowDirectives.flowDirective(
                    switchCase.getThen()
                );
            } else if (
                smartExpressions.asBoolean(
                    jsonPointer
                        .appendProperty("switch")
                        .appendProperty(switchItem.getName())
                        .appendProperty("when"),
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
