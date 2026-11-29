package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.DoTask;
import io.temporal.workflow.Workflow;

public final class DefaultDoWorkflow
    extends WorkflowAdapterActivity<DoTask>
    implements DoWorkflow
{

    private final SequentialWorkflow sequentialWorkflow;

    public DefaultDoWorkflow() {
        var smartExpressions = new SmartExpressions(
            new Expressions(JFlowPlugin.OBJECT_MAPPER)
        );
        super(smartExpressions, JFlowPlugin.OBJECT_MAPPER);
        this.sequentialWorkflow = new SequentialWorkflow(
            Workflow.newActivityStub(SetActivity.class),
            Workflow.newChildWorkflowStub(DoWorkflow.class),
            Workflow.newChildWorkflowStub(ForWorkflow.class),
            new WaitActivity(smartExpressions, JFlowPlugin.OBJECT_MAPPER)
        );
    }

    @Override
    ExecutionResult executionResult(
        JsonNode context,
        DoTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return sequentialWorkflow.executionResult(
            context,
            taskDefinition.getDo(),
            input,
            expressionScope
        );
    }
}
