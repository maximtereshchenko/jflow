package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.*;
import io.serverlessworkflow.types.Errors;
import io.temporal.activity.Activity;
import io.temporal.common.converter.DataConverter;
import io.temporal.workflowstreams.SubscribeOptions;
import io.temporal.workflowstreams.WorkflowStreamClient;
import java.util.List;

final class DefaultListenActivity implements TaskExecutionStrategy<ListenTask>, ListenActivity {

    private final TaskExecution<ListenTask> taskExecution;
    private final SmartExpressions smartExpressions;
    private final ApplicationFailures applicationFailures;
    private final ObjectMapper objectMapper;
    private final Uris uris;
    private final DataConverter dataConverter;
    private final String cloudEventWorkflowId;

    DefaultListenActivity(
        NoTimeoutPolicy noTimeoutPolicy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper,
        Uris uris,
        DataConverter dataConverter,
        String cloudEventWorkflowId
    ) {
        this.taskExecution = new TaskExecution<>(
            ListenTask.class,
            StartedTimestampSource.ACTIVITY,
            noTimeoutPolicy,
            this,
            smartExpressions,
            transformation,
            validation,
            flowDirectives,
            applicationFailures,
            objectMapper
        );
        this.objectMapper = objectMapper;
        this.smartExpressions = smartExpressions;
        this.uris = uris;
        this.dataConverter = dataConverter;
        this.applicationFailures = applicationFailures;
        this.cloudEventWorkflowId = cloudEventWorkflowId;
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
        var listenTaskConfiguration = taskDefinition.getListen();
        var listenTo = listenTaskConfiguration.getTo();
        var eventFilters = eventFilters(
            listenTo.getOneEventConsumptionStrategy(),
            listenTo.getAnyEventConsumptionStrategy(),
            listenTo.getAllEventConsumptionStrategy()
        );
        var cloudEventMatcher = new CloudEventMatcher(
            smartExpressions,
            uris,
            startedTaskDescriptor
        );
        var cloudEventConsumption = new CloudEventConsumption(
            eventFilters,
            cloudEventMatcher,
            cloudEventConsumptionCondition(
                listenTo.getOneEventConsumptionStrategy(),
                listenTo.getAnyEventConsumptionStrategy(),
                cloudEventMatcher,
                eventFilters,
                startedTaskDescriptor,
                input,
                expressionScope
            ),
            input,
            expressionScope
        );
        try (
            var workflowStreamClient = WorkflowStreamClient.newInstance(
                Activity.getExecutionContext().getWorkflowClient(),
                cloudEventWorkflowId
            );
            var subscription = workflowStreamClient.subscribe(
                SubscribeOptions.newBuilder()
                    .setTopics(cloudEventConsumption.cloudEventTypes().toArray(String[]::new))
                    .build()
            )
        ) {
            for (var workflowStreamItem : subscription) {
                var cloudEventDescriptors = cloudEventConsumption.onNext(
                    dataConverter.fromPayload(
                        workflowStreamItem.getPayload(),
                        CloudEventDescriptor.class,
                        CloudEventDescriptor.class
                    )
                );
                if (cloudEventDescriptors.isPresent()) {
                    return new ExecutionResult(
                        context,
                        objectMapper.valueToTree(
                            cloudEventDescriptors
                                .orElseThrow()
                                .stream()
                                .map(
                                    cloudEventDescriptor ->
                                        switch (listenTaskConfiguration.getRead()) {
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
            }
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.RUNTIME,
                    startedTaskDescriptor,
                    "Subscription closed",
                    "Expected to listen to more cloud events, but subscription was closed"
                )
            );
        }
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

    private CloudEventConsumptionCondition cloudEventConsumptionCondition(
        OneEventConsumptionStrategy oneEventConsumptionStrategy,
        AnyEventConsumptionStrategy anyEventConsumptionStrategy,
        CloudEventMatcher eventMatcher,
        List<EventFilter> eventFilters,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (oneEventConsumptionStrategy != null) {
            return new UntilSingleConsumedCloudEvent();
        }
        if (anyEventConsumptionStrategy != null) {
            var until = anyEventConsumptionStrategy.getUntil();
            if (until == null) {
                return new UntilSingleConsumedCloudEvent();
            }
            var expression = until.getAnyEventUntilCondition();
            if (expression != null) {
                return new UntilExpressionSatisfied(
                    expression,
                    smartExpressions,
                    expressionScope,
                    startedTaskDescriptor
                );
            }
            var eventConsumptionStrategy = until.getAnyEventUntilConsumed();
            var conditionEventFilters = eventFilters(
                eventConsumptionStrategy.getOneEventConsumptionStrategy(),
                eventConsumptionStrategy.getAnyEventConsumptionStrategy(),
                eventConsumptionStrategy.getAllEventConsumptionStrategy()
            );
            return new UntilCloudEventsConsumed(
                new CloudEventConsumption(
                    conditionEventFilters,
                    eventMatcher,
                    cloudEventConsumptionCondition(
                        eventConsumptionStrategy.getOneEventConsumptionStrategy(),
                        eventConsumptionStrategy.getAnyEventConsumptionStrategy(),
                        eventMatcher,
                        eventFilters,
                        startedTaskDescriptor,
                        input,
                        expressionScope
                    ),
                    input,
                    expressionScope
                ),
                conditionEventFilters
            );
        }
        return new UntilAllFiltersMatched(eventMatcher, input, expressionScope, eventFilters);
    }

    private List<EventFilter> eventFilters(
        OneEventConsumptionStrategy oneEventConsumptionStrategy,
        AnyEventConsumptionStrategy anyEventConsumptionStrategy,
        AllEventConsumptionStrategy allEventConsumptionStrategy
    ) {
        if (oneEventConsumptionStrategy != null) {
            return List.of(oneEventConsumptionStrategy.getOne());
        }
        if (anyEventConsumptionStrategy != null) {
            return anyEventConsumptionStrategy.getAny();
        }
        return allEventConsumptionStrategy.getAll();
    }
}
