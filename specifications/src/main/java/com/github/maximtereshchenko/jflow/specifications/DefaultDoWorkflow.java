package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.DoTask;

public final class DefaultDoWorkflow implements DoWorkflow {

    private final SequentialTaskListExecution sequentialTaskListExecution;

    public DefaultDoWorkflow() {
        this.sequentialTaskListExecution = new SequentialTaskListExecution(
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.objectMapper
        );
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
        return sequentialTaskListExecution.executionResult(
            context,
            startedTaskDescriptor.reference().appendProperty("do"),
            specificationWorkflowId,
            reusableComponents,
            taskDefinition.getDo(),
            input,
            expressionScope
        );
    }
}
