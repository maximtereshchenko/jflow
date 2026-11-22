package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.temporal.common.converter.EncodedValues;
import io.temporal.workflow.DynamicWorkflow;
import io.temporal.workflow.Workflow;

public final class SpecificationWorkflow
    extends SequentialWorkflow
    implements DynamicWorkflow
{

    private final SpecificationActivity specificationActivity =
        Workflow.newLocalActivityStub(SpecificationActivity.class);

    @Override
    public Object execute(EncodedValues args) {
        var chunks = Workflow.getInfo().getWorkflowType().split(":");
        return execute(
            specificationActivity
                .specification(chunks[0], chunks[1], chunks[2])
                .getDo(),
            new ExpressionVariables(args.get(JsonNode.class))
        ).taskInput();
    }
}
