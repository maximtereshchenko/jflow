package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.ListenTask;
import io.temporal.workflow.Workflow;
import java.util.ArrayList;
import java.util.List;

public final class DefaultListenWorkflow
    implements TaskExecutionStrategy<ListenTask>, ListenWorkflow
{

    private final TaskExecution<ListenTask> taskExecution;
    private final MultiTaskWorkflow multiTaskWorkflow;
    private final AggregationPolicy aggregationPolicy;
    private final ObjectMapper objectMapper;
    private final Transformation transformation;
    private final Validation validation;

    public DefaultListenWorkflow() {
        this.taskExecution = new TaskExecution<>(
            ListenTask.class,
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
        this.multiTaskWorkflow = new MultiTaskWorkflow(
            Dependencies.INSTANCE.synchronousExecutionPolicy,
            Dependencies.INSTANCE.durations,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.activityOptions
        );
        this.aggregationPolicy = Dependencies.INSTANCE.lastExecutionResultAggregationPolicy;
        this.objectMapper = Dependencies.INSTANCE.objectMapper;
        this.transformation = Dependencies.INSTANCE.transformation;
        this.validation = Dependencies.INSTANCE.validation;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        ListenTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var cloudEvents = cloudEvents(
            taskDefinition,
            startedTaskDescriptor,
            input,
            expressionScope
        );
        var subscriptionIterator = taskDefinition.getForeach();
        if (subscriptionIterator == null) {
            return new ExecutionResult(
                context,
                objectMapper.valueToTree(cloudEvents),
                FlowCommand.CONTINUE
            );
        }
        var output = new ArrayList<JsonNode>();
        var currentContext = context;
        for (var i = 0; i < cloudEvents.size(); i++) {
            var cloudEvent = cloudEvents.get(i);
            var taskScope = expressionScope
                .with(subscriptionIterator.getItem(), cloudEvent)
                .with(subscriptionIterator.getAt(), i)
                .withContext(currentContext); // todo port to for task
            var executionResult = multiTaskWorkflow.executionResult(
                currentContext,
                startedTaskDescriptor.reference(),
                JsonPointer.empty().appendProperty("foreach").appendProperty("do"),
                specificationWorkflowId,
                reusableComponents,
                startedTaskDescriptor.definition(),
                subscriptionIterator.getDo(),
                cloudEvent,
                taskScope,
                aggregationPolicy
            );
            var transformedOutput = transformation.transformed(
                startedTaskDescriptor,
                subscriptionIterator.getOutput(),
                executionResult.output(),
                taskScope
            );
            output.add(transformedOutput);
            validation.validate(
                startedTaskDescriptor,
                subscriptionIterator.getOutput(),
                transformedOutput
            );
            currentContext = transformation
                .transformed(
                    startedTaskDescriptor,
                    subscriptionIterator.getExport(),
                    transformedOutput,
                    taskScope.withOutput(transformedOutput)
                )
                .orElse(currentContext);
            validation.validate(
                startedTaskDescriptor,
                subscriptionIterator.getExport(),
                currentContext
            );
            if (executionResult.flowDirective() == FlowCommand.END) {
                return new ExecutionResult(
                    currentContext,
                    objectMapper.valueToTree(output),
                    FlowCommand.END
                );
            }
        }
        return new ExecutionResult(
            currentContext,
            objectMapper.valueToTree(output),
            FlowCommand.CONTINUE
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

    private List<JsonNode> cloudEvents(
        ListenTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return Workflow.newActivityStub(ListenActivity.class)
            .cloudEventDescriptors(taskDefinition, startedTaskDescriptor, input, expressionScope)
            .stream()
            .map(
                cloudEventDescriptor ->
                    switch (taskDefinition.getListen().getRead()) {
                        case DATA, RAW -> cloudEventDescriptor.data();
                        case ENVELOPE -> objectMapper.valueToTree(cloudEventDescriptor);
                        case null -> cloudEventDescriptor.data();
                    }
            )
            .toList();
    }
}
