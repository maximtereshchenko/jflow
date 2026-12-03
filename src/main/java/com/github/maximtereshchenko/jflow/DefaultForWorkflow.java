package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.ForTask;
import java.util.List;

public final class DefaultForWorkflow
    implements TaskExecution<ForTask>, ForWorkflow
{

    private final Activity<ForTask> activity;
    private final SmartExpressions smartExpressions;
    private final ObjectMapper objectMapper;
    private final SequentialWorkflow sequentialWorkflow;
    private final AggregationPolicy aggregationPolicy;

    public DefaultForWorkflow() {
        this.activity = new Activity<>(
            ForTask.class,
            StartedTimestampSource.WORKFLOW_RUN,
            Dependencies.INSTANCE.taskTimeoutPolicy,
            this,
            Dependencies.INSTANCE.smartExpressions,
            Dependencies.INSTANCE.transformation,
            Dependencies.INSTANCE.validation,
            Dependencies.INSTANCE.objectMapper
        );
        this.smartExpressions = Dependencies.INSTANCE.smartExpressions;
        this.objectMapper = Dependencies.INSTANCE.objectMapper;
        this.sequentialWorkflow = new SequentialWorkflow(
            Dependencies.INSTANCE.synchronousExecutionPolicy,
            Dependencies.INSTANCE.waitActivity,
            Dependencies.INSTANCE.durations,
            Dependencies.INSTANCE.activityOptions
        );
        this.aggregationPolicy =
            Dependencies.INSTANCE.lastExecutionResultAggregationPolicy;
    }

    @Override
    public ExecutionResult executionResult(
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
            executionResult = sequentialWorkflow.executionResult(
                executionResult.context(),
                startedTaskDescriptor.reference(),
                JsonPointer.empty().appendProperty("do"),
                startedTaskDescriptor.definition(),
                taskDefinition.getDo(),
                executionResult.output(),
                taskScope,
                aggregationPolicy
            );
        }
        return executionResult;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return activity.executionResult(
            context,
            notStartedTaskDescriptor,
            expressionScope
        );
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
