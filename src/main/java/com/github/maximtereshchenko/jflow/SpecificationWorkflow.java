package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.SetTask;
import io.temporal.common.converter.EncodedValues;
import io.temporal.workflow.DynamicWorkflow;
import io.temporal.workflow.Workflow;

public final class SpecificationWorkflow implements DynamicWorkflow {

    @Override
    public Object execute(EncodedValues args) {
        var expressionVariables = new ExpressionVariables(
            args.get(JsonNode.class)
        );
        for (var taskItem : specification().getDo()) {
            switch (taskItem.getTask().get()) {
                case SetTask setTask -> expressionVariables =
                    expressionVariables.withTaskInput(
                        Workflow.newActivityStub(SetActivity.class).execute(
                            setTask,
                            expressionVariables
                        )
                    );
                default -> throw new IllegalStateException();
            }
        }
        return expressionVariables.taskInput();
    }

    private io.serverlessworkflow.api.types.Workflow specification() {
        var chunks = Workflow.getInfo().getWorkflowType().split(":");
        return Workflow.newLocalActivityStub(
            SpecificationActivity.class
        ).specification(chunks[0], chunks[1], chunks[2]);
    }
}
