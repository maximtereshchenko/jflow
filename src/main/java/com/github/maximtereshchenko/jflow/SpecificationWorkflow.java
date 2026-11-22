package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.common.converter.EncodedValues;
import io.temporal.workflow.DynamicWorkflow;
import io.temporal.workflow.Workflow;

public final class SpecificationWorkflow
    extends SequentialWorkflow
    implements DynamicWorkflow
{

    @Override
    public Object execute(EncodedValues args) {
        return execute(
            specification().getDo(),
            new ExpressionVariables(args.get(JsonNode.class))
        ).taskInput();
    }

    private io.serverlessworkflow.api.types.Workflow specification() {
        var chunks = Workflow.getInfo().getWorkflowType().split(":");
        return Workflow.newLocalActivityStub(
            SpecificationActivity.class
        ).specification(chunks[0], chunks[1], chunks[2]);
    }
}
