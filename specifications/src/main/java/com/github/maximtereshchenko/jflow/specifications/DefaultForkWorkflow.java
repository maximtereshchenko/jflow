package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.ForkTask;
import io.serverlessworkflow.api.types.ForkTaskConfiguration;
import io.serverlessworkflow.api.types.TaskItem;
import io.temporal.workflow.Async;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import java.util.ArrayList;
import java.util.List;

public final class DefaultForkWorkflow implements ForkWorkflow {

    private final ObjectMapper objectMapper;
    private final ApplicationFailures applicationFailures;

    public DefaultForkWorkflow() {
        this.objectMapper = Dependencies.INSTANCE.objectMapper;
        this.applicationFailures = Dependencies.INSTANCE.applicationFailures;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        ForkTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var forkTaskConfiguration = taskDefinition.getFork();
        var promises = new ArrayList<Promise<ExecutionResult>>();
        var cancellationScope = Workflow.newCancellationScope(() ->
            collectPromises(
                promises,
                context,
                specificationWorkflowId,
                reusableComponents,
                startedTaskDescriptor,
                forkTaskConfiguration.getBranches(),
                input,
                expressionScope
            )
        );
        cancellationScope.run();
        if (promises.isEmpty()) {
            return new ExecutionResult(context, input, FlowCommand.CONTINUE);
        }
        var executionResult = executionResult(
            forkTaskConfiguration,
            cancellationScope,
            promises,
            context
        );
        if (executionResult.flowDirective() == FlowCommand.EXIT) {
            return new ExecutionResult(
                executionResult.context(),
                executionResult.output(),
                FlowCommand.CONTINUE
            );
        }
        return executionResult;
    }

    private void collectPromises(
        List<Promise<ExecutionResult>> promises,
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        List<TaskItem> taskItems,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        for (var i = 0; i < taskItems.size(); i++) {
            var taskItem = taskItems.get(i);
            var notStartedTaskDescriptor = new NotStartedTaskDescriptor(
                taskItem.getName(),
                startedTaskDescriptor
                    .reference()
                    .appendProperty("fork")
                    .appendProperty("branches")
                    .appendIndex(i)
                    .appendProperty(taskItem.getName()),
                objectMapper.valueToTree(taskItem.getTask()),
                input
            );
            promises.add(
                Async.function(() ->
                    applicationFailures.unwrappingApplicationFailure(() ->
                        Workflow.newChildWorkflowStub(TaskBaseWorkflow.class).executionResult(
                            context,
                            specificationWorkflowId,
                            reusableComponents,
                            notStartedTaskDescriptor,
                            taskItem.getTask(),
                            expressionScope
                        )
                    )
                )
            );
        }
    }

    private ExecutionResult executionResult(
        ForkTaskConfiguration forkTaskConfiguration,
        CancellationScope cancellationScope,
        List<Promise<ExecutionResult>> promises,
        JsonNode context
    ) {
        if (forkTaskConfiguration.isCompete()) {
            var executionResult = Promise.anyOf(promises).get();
            cancellationScope.cancel();
            return executionResult;
        }
        var executionResults = promises.stream().map(Promise::get).toList();
        return new ExecutionResult(
            context,
            objectMapper.valueToTree(
                executionResults.stream().map(ExecutionResult::output).toList()
            ),
            executionResults
                .stream()
                .map(ExecutionResult::flowDirective)
                .filter(flowDirective -> flowDirective == FlowCommand.END)
                .findAny()
                .orElse(FlowCommand.CONTINUE)
        );
    }
}
