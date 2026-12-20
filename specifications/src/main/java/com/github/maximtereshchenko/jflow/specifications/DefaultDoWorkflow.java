package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.DoTask;

public final class DefaultDoWorkflow implements DoWorkflow {

    private final AggregationPolicy aggregationPolicy;
    private final MultiTaskWorkflow multiTaskWorkflow;

    public DefaultDoWorkflow() {
        this.multiTaskWorkflow = new MultiTaskWorkflow(
            Dependencies.INSTANCE.synchronousExecutionPolicy,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.objectMapper
        );
        this.aggregationPolicy = Dependencies.INSTANCE.lastExecutionResultAggregationPolicy;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        DoTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return multiTaskWorkflow.executionResult(
            context,
            startedTaskDescriptor.reference().appendProperty("do"),
            specificationWorkflowId,
            reusableComponents,
            taskDefinition.getDo(),
            input,
            expressionScope,
            aggregationPolicy
        );
    }
}
