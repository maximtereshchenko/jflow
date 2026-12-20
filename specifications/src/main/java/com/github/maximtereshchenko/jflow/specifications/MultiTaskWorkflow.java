package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.Task;
import io.serverlessworkflow.api.types.TaskItem;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.TemporalFailure;
import io.temporal.workflow.Async;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.function.Supplier;

final class MultiTaskWorkflow {

    private final ExecutionPolicy executionPolicy;
    private final ApplicationFailures applicationFailures;
    private final ObjectMapper objectMapper;

    MultiTaskWorkflow(
        ExecutionPolicy executionPolicy,
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper
    ) {
        this.executionPolicy = executionPolicy;
        this.applicationFailures = applicationFailures;
        this.objectMapper = objectMapper;
    }

    ExecutionResult executionResult(
        JsonNode context,
        JsonPointer jsonPointer,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        List<TaskItem> taskItems,
        JsonNode input,
        ExpressionScope expressionScope,
        AggregationPolicy aggregationPolicy
    ) {
        var promises = new ArrayList<Promise<ExecutionResult>>();
        var cancellationScope = Workflow.newCancellationScope(() ->
            collectPromises(
                promises,
                context,
                jsonPointer,
                specificationWorkflowId,
                reusableComponents,
                taskItems,
                input,
                expressionScope
            )
        );
        cancellationScope.run();
        if (promises.isEmpty()) {
            return new ExecutionResult(context, input, FlowCommand.CONTINUE);
        }
        var executionResult = aggregationPolicy.output(cancellationScope, promises, context);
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
        JsonPointer jsonPointer,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        List<TaskItem> taskItems,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var executionResult = new ExecutionResult(context, input, FlowCommand.CONTINUE);
        var index = 0;
        while (index < taskItems.size()) {
            var taskItem = taskItems.get(index);
            var notStartedTaskDescriptor = new NotStartedTaskDescriptor(
                taskItem.getName(),
                jsonPointer.appendIndex(index).appendProperty(taskItem.getName()),
                objectMapper.valueToTree(taskItem.getTask()),
                executionResult.output()
            );
            var promise = promise(
                specificationWorkflowId,
                reusableComponents,
                executionResult,
                notStartedTaskDescriptor,
                taskItem.getTask(),
                expressionScope
            );
            promises.add(promise);
            executionResult = executionPolicy.executionResult(promise, context, input);
            var next = index(
                notStartedTaskDescriptor,
                executionResult.flowDirective(),
                index,
                taskItems
            );
            if (next.isEmpty()) {
                return;
            }
            index = next.getAsInt();
        }
    }

    private OptionalInt index(
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        FlowDirective flowDirective,
        int index,
        List<TaskItem> taskItems
    ) {
        return switch (flowDirective) {
            case FlowCommand.CONTINUE -> OptionalInt.of(index + 1);
            case FlowCommand.EXIT, FlowCommand.END -> OptionalInt.empty();
            case TaskNameDirective taskNameDirective -> OptionalInt.of(
                index(notStartedTaskDescriptor, taskItems, taskNameDirective)
            );
        };
    }

    private int index(
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        List<TaskItem> taskItems,
        TaskNameDirective taskNameDirective
    ) {
        for (var i = 0; i < taskItems.size(); i++) {
            if (taskItems.get(i).getName().equals(taskNameDirective.value())) {
                return i;
            }
        }
        throw applicationFailures.applicationFailure(
            new ErrorDescriptor(
                ErrorDescriptor.Standard.CONFIGURATION,
                notStartedTaskDescriptor,
                "Invalid flow directive",
                "Could not find task '%s'".formatted(taskNameDirective.value())
            )
        );
    }

    private Promise<ExecutionResult> promise(
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        ExecutionResult executionResult,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        Task task,
        ExpressionScope expressionScope
    ) {
        return Async.function(() ->
            withUnwrappedApplicationFailure(() ->
                Workflow.newChildWorkflowStub(TaskBaseWorkflow.class).executionResult(
                    executionResult.context(),
                    specificationWorkflowId,
                    reusableComponents,
                    notStartedTaskDescriptor,
                    task,
                    expressionScope
                        .withContext(executionResult.context())
                        .withInput(executionResult.output())
                )
            )
        );
    }

    private ExecutionResult withUnwrappedApplicationFailure(Supplier<ExecutionResult> supplier) {
        try {
            return supplier.get();
        } catch (TemporalFailure e) {
            for (var cause = e.getCause(); cause != null; cause = cause.getCause()) {
                if (
                    cause instanceof ApplicationFailure applicationFailure &&
                    applicationFailure.getType().equals(ApplicationFailures.TYPE)
                ) {
                    throw applicationFailure;
                }
            }
            throw e;
        }
    }
}
