package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.ForTask;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

@WorkflowInterface
public interface ForWorkflow {
    @WorkflowMethod
    WorkflowOutput execute(
        ForTask forTask,
        ExpressionVariables expressionVariables
    );
}
