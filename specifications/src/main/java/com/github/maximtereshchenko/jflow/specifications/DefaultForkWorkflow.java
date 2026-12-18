package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.Document;
import io.serverlessworkflow.api.types.ForkTask;

public final class DefaultForkWorkflow implements TaskExecution<ForkTask>, ForkWorkflow {

    private final TaskActivity<ForkTask> activity;
    private final ArrayAggregationPolicy arrayAggregationPolicy;
    private final FirstExecutionResultAggregationPolicy firstExecutionResultAggregationPolicy;
    private final MultiTaskWorkflow multiTaskWorkflow;

    public DefaultForkWorkflow() {
        this.activity = new TaskActivity<>(
            ForkTask.class,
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
        this.multiTaskWorkflow = new MultiTaskWorkflow(
            Dependencies.INSTANCE.asynchronousExecutionPolicy,
            Dependencies.INSTANCE.durations,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.activityOptions
        );
        this.firstExecutionResultAggregationPolicy =
            Dependencies.INSTANCE.firstExecutionResultAggregationPolicy;
        this.arrayAggregationPolicy = Dependencies.INSTANCE.arrayAggregationPolicy;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        Document document,
        ForkTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return multiTaskWorkflow.executionResult(
            context,
            startedTaskDescriptor.reference(),
            JsonPointer.empty().appendProperty("fork").appendProperty("branches"),
            document,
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

    private AggregationPolicy aggregationPolicy(ForkTask taskDefinition) {
        if (taskDefinition.getFork().isCompete()) {
            return firstExecutionResultAggregationPolicy;
        }
        return arrayAggregationPolicy;
    }
}
