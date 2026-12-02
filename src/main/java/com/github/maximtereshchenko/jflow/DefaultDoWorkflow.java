package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.DoTask;

public final class DefaultDoWorkflow
    extends WorkflowAdapterActivity<DoTask>
    implements DoWorkflow
{

    private final SequentialWorkflow sequentialWorkflow;

    public DefaultDoWorkflow() {
        super(
            DoTask.class,
            Dependencies.INSTANCE.smartExpressions,
            Dependencies.INSTANCE.transformation,
            Dependencies.INSTANCE.validation,
            Dependencies.INSTANCE.objectMapper,
            StartedTimestampSource.WORKFLOW_RUN,
            Dependencies.INSTANCE.durations
        );
        this.sequentialWorkflow = Dependencies.INSTANCE.sequentialWorkflow;
    }

    @Override
    ExecutionResult executionResult(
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
            expressionScope
        );
    }
}
