package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.ForTask;
import io.serverlessworkflow.api.types.ForTaskConfiguration;
import java.util.List;

public final class DefaultForWorkflow implements TaskExecutionStrategy<ForTask>, ForWorkflow {

    private final TaskExecution<ForTask> taskExecution;
    private final TaskListIteration<ForTask> taskTaskListIteration;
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
        this.taskTaskListIteration = new TaskListIteration<>(
            new WhileExpressionIterationStopCondition(Dependencies.INSTANCE.smartExpressions),
            new MultiTaskWorkflow(
                Dependencies.INSTANCE.synchronousExecutionPolicy,
                Dependencies.INSTANCE.durations,
                Dependencies.INSTANCE.applicationFailures,
                Dependencies.INSTANCE.activityOptions
            ),
            Dependencies.INSTANCE.lastExecutionResultAggregationPolicy
        );
        this.objectMapper = Dependencies.INSTANCE.objectMapper;
        this.smartExpressions = Dependencies.INSTANCE.smartExpressions;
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
        return taskTaskListIteration.executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            taskDefinition,
            startedTaskDescriptor,
            items(startedTaskDescriptor, parameters, input, expressionScope),
            parameters.getEach(),
            parameters.getAt(),
            taskDefinition.getDo(),
            input,
            expressionScope
        );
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
}
