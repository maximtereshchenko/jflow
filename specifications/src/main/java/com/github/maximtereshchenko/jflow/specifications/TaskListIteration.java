package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.TaskBase;
import io.serverlessworkflow.api.types.TaskItem;
import java.util.List;

final class TaskListIteration<T extends TaskBase> {

    private final IterationStopCondition<T> iterationStopCondition;
    private final MultiTaskWorkflow multiTaskWorkflow;
    private final AggregationPolicy aggregationPolicy;

    TaskListIteration(
        IterationStopCondition<T> iterationStopCondition,
        MultiTaskWorkflow multiTaskWorkflow,
        AggregationPolicy aggregationPolicy
    ) {
        this.iterationStopCondition = iterationStopCondition;
        this.multiTaskWorkflow = multiTaskWorkflow;
        this.aggregationPolicy = aggregationPolicy;
    }

    ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        T taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        List<?> items,
        String itemName,
        String indexName,
        List<TaskItem> taskItems,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var executionResult = new ExecutionResult(context, input, FlowCommand.CONTINUE);
        for (var i = 0; i < items.size(); i++) {
            var taskScope = expressionScope.with(itemName, items.get(i)).with(indexName, i);
            if (
                !iterationStopCondition.shouldContinue(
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
                taskItems,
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
}
