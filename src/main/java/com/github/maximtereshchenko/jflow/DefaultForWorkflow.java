package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.ForTask;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.Workflow;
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
        for (var i = 0; i < items.size(); i++) {
            current = current.with(
                Map.of(
                    parameters.getEach(),
                    jsonNodeActivity.jsonNode(items.get(i)),
                    parameters.getAt(),
                    jsonNodeActivity.jsonNode(i)
                )
            );
            if (!shouldContinue(forTask, current)) {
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
        var jsonNode = evaluatedExpressionActivity.evaluated(
            expression,
            expressionVariables
        );
        if (!jsonNode.isBoolean()) {
            throw ApplicationFailure.newNonRetryableFailure(
                "Expression '%s' evaluated to non-boolean",
                ErrorCode.VALIDATION,
                expression
            );
        }
        return jsonNode.asBoolean();
    }

    private JsonNode items(
        ForTask forTask,
        ExpressionVariables expressionVariables
    ) {
        var in = forTask.getFor().getIn();
        var expression = in.getForInExpression();
        if (expression != null) {
            return items(expression, expressionVariables);
        }
        return jsonNodeActivity.jsonNode(in.getForInInlineArray());
    }

    private JsonNode items(
        String expression,
        ExpressionVariables expressionVariables
    ) {
        var jsonNode = Workflow.newLocalActivityStub(
            EvaluatedExpressionActivity.class
        ).evaluated(expression, expressionVariables);
        if (!jsonNode.isArray()) {
            throw ApplicationFailure.newNonRetryableFailure(
                "Expression '%s' evaluated to non-array",
                ErrorCode.VALIDATION,
                expression
            );
        }
        return jsonNode;
    }
}
