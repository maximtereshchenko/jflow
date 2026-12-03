package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.DoTask;

public final class DefaultDoWorkflow
    implements TaskExecution<DoTask>, DoWorkflow
{

    private final Activity<DoTask> activity;
    private final SequentialWorkflow sequentialWorkflow;
    private final AggregationPolicy aggregationPolicy;

    public DefaultDoWorkflow() {
        this.activity = new Activity<>(
            DoTask.class,
            StartedTimestampSource.WORKFLOW_RUN,
            Dependencies.INSTANCE.taskTimeoutPolicy,
            this,
            Dependencies.INSTANCE.smartExpressions,
            Dependencies.INSTANCE.transformation,
            Dependencies.INSTANCE.validation,
            Dependencies.INSTANCE.objectMapper
        );
        this.sequentialWorkflow = new SequentialWorkflow(
            Dependencies.INSTANCE.synchronousExecutionPolicy,
            Dependencies.INSTANCE.waitActivity,
            Dependencies.INSTANCE.durations,
            Dependencies.INSTANCE.activityOptions
        );
        this.aggregationPolicy =
            Dependencies.INSTANCE.lastExecutionResultAggregationPolicy;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        DoTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return sequentialWorkflow.executionResult(
            context,
            startedTaskDescriptor.reference(),
            JsonPointer.empty().appendProperty("do"),
            startedTaskDescriptor.definition(),
            taskDefinition.getDo(),
            input,
            expressionScope,
            aggregationPolicy
        );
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
}
