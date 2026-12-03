package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.ForkTask;

public final class DefaultForkWorkflow
    implements TaskExecution<ForkTask>, ForkWorkflow
{

    private final Activity<ForkTask> activity;
    private final SequentialWorkflow sequentialWorkflow;
    private final FirstExecutionResultAggregationPolicy firstExecutionResultAggregationPolicy;
    private final ArrayAggregationPolicy arrayAggregationPolicy;

    public DefaultForkWorkflow() {
        this.activity = new Activity<>(
            ForkTask.class,
            StartedTimestampSource.WORKFLOW_RUN,
            Dependencies.INSTANCE.taskTimeoutPolicy,
            this,
            Dependencies.INSTANCE.smartExpressions,
            Dependencies.INSTANCE.transformation,
            Dependencies.INSTANCE.validation,
            Dependencies.INSTANCE.objectMapper
        );
        this.sequentialWorkflow = new SequentialWorkflow(
            Dependencies.INSTANCE.asynchronousExecutionPolicy,
            Dependencies.INSTANCE.waitActivity,
            Dependencies.INSTANCE.durations,
            Dependencies.INSTANCE.activityOptions
        );
        this.firstExecutionResultAggregationPolicy =
            Dependencies.INSTANCE.firstExecutionResultAggregationPolicy;
        this.arrayAggregationPolicy =
            Dependencies.INSTANCE.arrayAggregationPolicy;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        ForkTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return sequentialWorkflow.executionResult(
            context,
            startedTaskDescriptor.reference(),
            JsonPointer.empty()
                .appendProperty("fork")
                .appendProperty("branches"),
            startedTaskDescriptor.definition(),
            taskDefinition.getFork().getBranches(),
            input,
            expressionScope,
            aggregationPolicy(taskDefinition)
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

    private AggregationPolicy aggregationPolicy(ForkTask taskDefinition) {
        if (taskDefinition.getFork().isCompete()) {
            return firstExecutionResultAggregationPolicy;
        }
        return arrayAggregationPolicy;
    }
}
