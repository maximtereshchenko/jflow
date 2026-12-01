package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.DoTask;

public final class DefaultDoWorkflow
    extends WorkflowAdapterActivity<DoTask>
    implements DoWorkflow
{

    public DefaultDoWorkflow() {
        super(
            Dependencies.INSTANCE.smartExpressions,
            Dependencies.INSTANCE.durations,
            StartedTimestampSource.WORKFLOW_RUN,
            Dependencies.INSTANCE.objectMapper
        );
    }

    @Override
    ExecutionResult executionResult(
        JsonNode context,
        DoTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return Dependencies.INSTANCE.sequentialWorkflow.executionResult(
            context,
            taskDefinition.getDo(),
            input,
            expressionScope
        );
    }
}
