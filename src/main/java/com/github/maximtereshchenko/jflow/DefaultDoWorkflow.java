package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.DoTask;

public final class DefaultDoWorkflow
    extends SequentialWorkflow
    implements DoWorkflow
{

    @Override
    public WorkflowOutput execute(
        DoTask doTask,
        ExpressionVariables expressionVariables
    ) {
        return execute(
            doTask.getDo(),
            expressionVariables.withRawTaskInput(
                expressionVariables.taskInput()
            )
        ).workflowOutput();
    }
}
