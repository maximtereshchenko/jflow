package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.DoTask;

public final class DefaultDoWorkflow
    extends WorkflowAdapterActivity<DoTask>
    implements DoWorkflow
{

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
