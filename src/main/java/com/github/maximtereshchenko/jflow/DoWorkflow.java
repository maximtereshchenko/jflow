package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.DoTask;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

@WorkflowInterface
public interface DoWorkflow {
    @WorkflowMethod
    WorkflowOutput execute(
        DoTask doTask,
        ExpressionVariables expressionVariables
    );
}
