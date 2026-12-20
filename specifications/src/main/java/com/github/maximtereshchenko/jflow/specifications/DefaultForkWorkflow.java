package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.ForkTask;

public final class DefaultForkWorkflow implements ForkWorkflow {

    private final MultiTaskWorkflow multiTaskWorkflow;
    private final ArrayAggregationPolicy arrayAggregationPolicy;
    private final FirstExecutionResultAggregationPolicy firstExecutionResultAggregationPolicy;

    public DefaultForkWorkflow() {
        this.multiTaskWorkflow = new MultiTaskWorkflow(
            Dependencies.INSTANCE.asynchronousExecutionPolicy,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.objectMapper
        );
        this.arrayAggregationPolicy = Dependencies.INSTANCE.arrayAggregationPolicy;
        this.firstExecutionResultAggregationPolicy =
            Dependencies.INSTANCE.firstExecutionResultAggregationPolicy;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        ForkTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return multiTaskWorkflow.executionResult(
            context,
            startedTaskDescriptor.reference().appendProperty("fork").appendProperty("branches"),
            specificationWorkflowId,
            reusableComponents,
            taskDefinition.getFork().getBranches(),
            input,
            expressionScope,
            aggregationPolicy(taskDefinition)
        );
    }

    private AggregationPolicy aggregationPolicy(ForkTask taskDefinition) {
        if (taskDefinition.getFork().isCompete()) {
            return firstExecutionResultAggregationPolicy;
        }
        return arrayAggregationPolicy;
    }
}
