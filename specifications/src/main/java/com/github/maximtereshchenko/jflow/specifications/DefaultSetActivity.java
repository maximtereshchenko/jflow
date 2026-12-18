package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.Document;
import io.serverlessworkflow.api.types.SetTask;

final class DefaultSetActivity implements TaskExecution<SetTask>, SetActivity {

    private final TaskActivity<SetTask> activity;
    private final SmartExpressions smartExpressions;

    DefaultSetActivity(
        NoTimeoutPolicy noTimeoutPolicy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper
    ) {
        this.activity = new TaskActivity<>(
            SetTask.class,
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
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        Document document,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return activity.executionResult(
            context,
            document,
            notStartedTaskDescriptor,
            expressionScope
        );
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        Document document,
        SetTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return new ExecutionResult(
            context,
            smartExpressions.evaluated(
                startedTaskDescriptor,
                taskDefinition.getSet().get(),
                input,
                expressionScope
            ),
            FlowCommand.CONTINUE
        );
    }
}
