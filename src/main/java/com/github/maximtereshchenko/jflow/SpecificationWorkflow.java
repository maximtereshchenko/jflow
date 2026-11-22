package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.SetTask;
import io.temporal.common.converter.EncodedValues;
import io.temporal.workflow.DynamicWorkflow;
import io.temporal.workflow.Workflow;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;

public final class SpecificationWorkflow implements DynamicWorkflow {

    @Override
    public Object execute(EncodedValues args) {
        try {
            @SuppressWarnings("unchecked")
            var state = new State(args.get(0, Map.class));
            for (var taskItem : specification().getDo()) {
                switch (taskItem.getTask().get()) {
                    case SetTask setTask -> state = Workflow.newActivityStub(
                        SetActivity.class
                    ).execute(setTask, state);
                    default -> throw new IllegalStateException();
                }
            }
            return state;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private io.serverlessworkflow.api.types.Workflow specification() {
        var chunks = Workflow.getInfo().getWorkflowType().split(":");
        return Workflow.newLocalActivityStub(
            SpecificationActivity.class
        ).specification(chunks[0], chunks[1], chunks[2]);
    }
}
