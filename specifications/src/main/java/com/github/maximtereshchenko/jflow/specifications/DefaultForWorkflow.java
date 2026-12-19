package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.ForTask;
import io.serverlessworkflow.api.types.ForTaskConfiguration;
import java.util.List;

public final class DefaultForWorkflow implements TaskExecutionStrategy<ForTask>, ForWorkflow {

    private final TaskExecution<ForTask> taskExecution;
    private final AggregationPolicy aggregationPolicy;
    private final MultiTaskWorkflow multiTaskWorkflow;
    private final ObjectMapper objectMapper;
    private final SmartExpressions smartExpressions;

    public DefaultForWorkflow() {
        this.taskExecution = new TaskExecution<>(
            ForTask.class,
            StartedTimestampSource.WORKFLOW,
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
            Dependencies.INSTANCE.durations,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.activityOptions
        );
        this.aggregationPolicy = Dependencies.INSTANCE.lastExecutionResultAggregationPolicy;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        ForTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var parameters = taskDefinition.getFor();
        var items = items(startedTaskDescriptor, parameters, input, expressionScope);
        var executionResult = new ExecutionResult(context, input, FlowCommand.CONTINUE);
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
                specificationWorkflowId,
                reusableComponents,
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
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return taskExecution.executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            notStartedTaskDescriptor,
            expressionScope
        );
    }

    private List<JsonNode> items(
        StartedTaskDescriptor startedTaskDescriptor,
        ForTaskConfiguration forTaskConfiguration,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var in = forTaskConfiguration.getIn();
        var expression = in.getForInExpression();
        if (expression != null) {
            return smartExpressions.asList(
                startedTaskDescriptor,
                expression,
                input,
                expressionScope
            );
        }
        return in.getForInInlineArray().stream().<JsonNode>map(objectMapper::valueToTree).toList();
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
            startedTaskDescriptor,
            expression,
            input,
            expressionScope
        );
    }
}
