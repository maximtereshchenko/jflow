package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.ForTask;
import java.util.List;

public final class DefaultForWorkflow
    extends WorkflowAdapterActivity<ForTask>
    implements ForWorkflow
{

    public DefaultForWorkflow() {
        super(
            ForTask.class,
            Dependencies.INSTANCE.smartExpressions,
            Dependencies.INSTANCE.objectMapper,
            StartedTimestampSource.WORKFLOW_RUN,
            Dependencies.INSTANCE.durations
        );
    }

    @Override
    ExecutionResult executionResult(
        JsonNode context,
        ForTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var items = items(taskDefinition, input, expressionScope);
        var executionResult = new ExecutionResult(context, input);
        var parameters = taskDefinition.getFor();
        for (var i = 0; i < items.size(); i++) {
            var taskScope = expressionScope
                .with(parameters.getEach(), items.get(i))
                .with(parameters.getAt(), i);
            if (
                !shouldContinue(
                    taskDefinition,
                    executionResult.output(),
                    taskScope
                )
            ) {
                break;
            }
            executionResult =
                Dependencies.INSTANCE.sequentialWorkflow.executionResult(
                    executionResult.context(),
                    startedTaskDescriptor.reference(),
                    JsonPointer.empty().appendProperty("do"),
                    startedTaskDescriptor.definition(),
                    taskDefinition.getDo(),
                    executionResult.output(),
                    taskScope
                );
        }
        return executionResult;
    }

    private boolean shouldContinue(
        ForTask forTask,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var expression = forTask.getWhile();
        if (expression == null) {
            return true;
        }
        return Dependencies.INSTANCE.smartExpressions.asBoolean(
            expression,
            input,
            expressionScope
        );
    }

    private List<JsonNode> items(
        ForTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var in = taskDefinition.getFor().getIn();
        var expression = in.getForInExpression();
        if (expression != null) {
            return Dependencies.INSTANCE.smartExpressions.asList(
                expression,
                input,
                expressionScope
            );
        }
        return in
            .getForInInlineArray()
            .stream()
            .<JsonNode>map(Dependencies.INSTANCE.objectMapper::valueToTree)
            .toList();
    }
}
