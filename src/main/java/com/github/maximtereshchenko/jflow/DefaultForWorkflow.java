package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.ForTask;
import io.serverlessworkflow.api.types.ForTaskConfiguration;
import java.util.List;

public final class DefaultForWorkflow
    implements TaskExecution<ForTask>, ForWorkflow
{

    private final TaskActivity<ForTask> activity;
    private final SmartExpressions smartExpressions;
    private final ObjectMapper objectMapper;
    private final MultiTaskWorkflow multiTaskWorkflow;
    private final AggregationPolicy aggregationPolicy;

    public DefaultForWorkflow() {
        this.activity = new TaskActivity<>(
            ForTask.class,
            StartedTimestampSource.WORKFLOW_RUN,
            Dependencies.INSTANCE.taskTimeoutPolicy,
            this,
            Dependencies.INSTANCE.smartExpressions,
            Dependencies.INSTANCE.transformation,
            Dependencies.INSTANCE.validation,
            Dependencies.INSTANCE.flowDirectives,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.objectMapper
        );
        this.smartExpressions = Dependencies.INSTANCE.smartExpressions;
        this.objectMapper = Dependencies.INSTANCE.objectMapper;
        this.multiTaskWorkflow = new MultiTaskWorkflow(
            Dependencies.INSTANCE.synchronousExecutionPolicy,
            Dependencies.INSTANCE.waitActivity,
            Dependencies.INSTANCE.durations,
            Dependencies.INSTANCE.applicationFailures,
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
        var parameters = taskDefinition.getFor();
        var jsonPointer = startedTaskDescriptor
            .reference()
            .appendProperty("for");
        var items = items(jsonPointer, parameters, input, expressionScope);
        var executionResult = new ExecutionResult(
            context,
            input,
            FlowCommand.CONTINUE
        );
        for (var i = 0; i < items.size(); i++) {
            var taskScope = expressionScope
                .with(parameters.getEach(), items.get(i))
                .with(parameters.getAt(), i);
            if (
                !shouldContinue(
                    taskDefinition,
                    startedTaskDescriptor,
                    executionResult.output(),
                    taskScope
                )
            ) {
                break;
            }
            executionResult = multiTaskWorkflow.executionResult(
                executionResult.context(),
                startedTaskDescriptor.reference(),
                JsonPointer.empty().appendProperty("do"),
                startedTaskDescriptor.definition(),
                taskDefinition.getDo(),
                executionResult.output(),
                taskScope,
                aggregationPolicy
            );
            if (executionResult.flowDirective() == FlowCommand.END) {
                return executionResult;
            }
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

    private List<JsonNode> items(
        JsonPointer jsonPointer,
        ForTaskConfiguration forTaskConfiguration,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var in = forTaskConfiguration.getIn();
        var expression = in.getForInExpression();
        if (expression != null) {
            return smartExpressions.asList(
                jsonPointer.appendProperty("in"),
                expression,
                input,
                expressionScope
            );
        }
        return in
            .getForInInlineArray()
            .stream()
            .<JsonNode>map(objectMapper::valueToTree)
            .toList();
    }

    private boolean shouldContinue(
        ForTask forTask,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var expression = forTask.getWhile();
        if (expression == null) {
            return true;
        }
        return smartExpressions.asBoolean(
            startedTaskDescriptor.reference().appendProperty("while"),
            expression,
            input,
            expressionScope
        );
    }
}
