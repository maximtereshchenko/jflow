package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.ListenTask;
import io.temporal.workflow.Workflow;

public final class DefaultListenWorkflow
    implements TaskExecutionStrategy<ListenTask>, ListenWorkflow
{

    private final TaskExecution<ListenTask> taskExecution;
    private final ObjectMapper objectMapper;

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
        this.objectMapper = Dependencies.INSTANCE.objectMapper;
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
        return new ExecutionResult(
            context,
            objectMapper.valueToTree(
                Workflow.newActivityStub(ListenActivity.class)
                    .cloudEventDescriptors(
                        taskDefinition,
                        startedTaskDescriptor,
                        input,
                        expressionScope
                    )
                    .stream()
                    .map(
                        cloudEventDescriptor ->
                            switch (taskDefinition.getListen().getRead()) {
                                case DATA, RAW -> cloudEventDescriptor.data();
                                case ENVELOPE -> cloudEventDescriptor;
                                case null -> cloudEventDescriptor.data();
                            }
                    )
                    .toList()
            ),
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
}
