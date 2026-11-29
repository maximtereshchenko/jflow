package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.ForTask;
import io.temporal.workflow.Workflow;
import java.util.List;

public final class DefaultForWorkflow
    extends WorkflowAdapterActivity<ForTask>
    implements ForWorkflow
{

    private final SequentialWorkflow sequentialWorkflow;
    private final SmartExpressions smartExpressions;
    private final ObjectMapper objectMapper;

    public DefaultForWorkflow() {
        var smartExpressionsInstance = new SmartExpressions(
            new Expressions(JFlowPlugin.OBJECT_MAPPER)
        );
        super(smartExpressionsInstance, JFlowPlugin.OBJECT_MAPPER);
        this.sequentialWorkflow = new SequentialWorkflow(
            Workflow.newActivityStub(SetActivity.class),
            Workflow.newChildWorkflowStub(DoWorkflow.class),
            Workflow.newChildWorkflowStub(ForWorkflow.class),
            new WaitActivity(
                smartExpressionsInstance,
                JFlowPlugin.OBJECT_MAPPER
            )
        );
        this.smartExpressions = smartExpressionsInstance;
        this.objectMapper = JFlowPlugin.OBJECT_MAPPER;
    }

    @Override
    ExecutionResult executionResult(
        JsonNode context,
        ForTask taskDefinition,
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
            executionResult = sequentialWorkflow.executionResult(
                executionResult.context(),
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
        return smartExpressions.asBoolean(expression, input, expressionScope);
    }

    private List<JsonNode> items(
        ForTask taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var in = taskDefinition.getFor().getIn();
        var expression = in.getForInExpression();
        if (expression != null) {
            return smartExpressions.asList(expression, input, expressionScope);
        }
        return in
            .getForInInlineArray()
            .stream()
            .<JsonNode>map(objectMapper::valueToTree)
            .toList();
    }
}
