package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.ForTask;
import io.temporal.workflow.Workflow;
import java.util.List;
import java.util.Map;

public final class DefaultForWorkflow
    extends SequentialWorkflow
    implements ForWorkflow
{

    private final JsonNodeActivity jsonNodeActivity =
        Workflow.newLocalActivityStub(JsonNodeActivity.class);
    private final EvaluatedExpressionActivity evaluatedExpressionActivity =
        Workflow.newLocalActivityStub(EvaluatedExpressionActivity.class);

    @Override
    public WorkflowOutput execute(
        ForTask forTask,
        ExpressionVariables expressionVariables
    ) {
        var current = expressionVariables;
        var parameters = forTask.getFor();
        var items = items(forTask, current);
        current = current.withRawTaskInput(current.taskInput());
        for (var i = 0; i < items.size(); i++) {
            current = current.with(
                Map.of(
                    parameters.getEach(),
                    items.get(i),
                    parameters.getAt(),
                    jsonNodeActivity.jsonNode(i)
                )
            );
            if (
                !shouldContinue(
                    forTask,
                    current.withRawTaskInput(expressionVariables.rawTaskInput())
                )
            ) {
                break;
            }
            current = execute(forTask.getDo(), current);
        }
        return current.workflowOutput();
    }

    private boolean shouldContinue(
        ForTask forTask,
        ExpressionVariables expressionVariables
    ) {
        var expression = forTask.getWhile();
        if (expression == null) {
            return true;
        }
        return evaluatedExpressionActivity.toBoolean(
            expression,
            expressionVariables
        );
    }

    private List<JsonNode> items(
        ForTask forTask,
        ExpressionVariables expressionVariables
    ) {
        var in = forTask.getFor().getIn();
        var expression = in.getForInExpression();
        if (expression != null) {
            return evaluatedExpressionActivity.toList(
                expression,
                expressionVariables
            );
        }
        return in
            .getForInInlineArray()
            .stream()
            .map(jsonNodeActivity::jsonNode)
            .toList();
    }
}
