package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import io.serverlessworkflow.api.types.*;
import io.temporal.activity.Activity;
import io.temporal.workflowstreams.WorkflowStreamClient;
import java.net.URI;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

final class DefaultEmitActivity implements TaskExecutionStrategy<EmitTask>, EmitActivity {

    private final TaskExecution<EmitTask> taskExecution;
    private final SmartExpressions smartExpressions;
    private final Uris uris;
    private final String cloudEventWorkflowId;

    DefaultEmitActivity(
        NoTimeoutPolicy noTimeoutPolicy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper,
        Uris uris,
        String cloudEventWorkflowId
    ) {
        this.taskExecution = new TaskExecution<>(
            EmitTask.class,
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
        this.smartExpressions = smartExpressions;
        this.uris = uris;
        this.cloudEventWorkflowId = cloudEventWorkflowId;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        EmitTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var eventProperties = taskDefinition.getEmit().getEvent().getWith();
        if (eventProperties == null) {
            return new ExecutionResult(context, input, FlowCommand.CONTINUE);
        }
        try (
            var workflowStreamClient = WorkflowStreamClient.newInstance(
                Activity.getExecutionContext().getWorkflowClient(),
                cloudEventWorkflowId
            )
        ) {
            var cloudEventDescriptor = new CloudEventDescriptor(
                "1.0",
                id(eventProperties.getId()),
                source(
                    eventProperties.getSource(),
                    specificationWorkflowId,
                    startedTaskDescriptor,
                    input,
                    expressionScope
                ),
                eventProperties.getType(),
                time(eventProperties.getTime(), startedTaskDescriptor, input, expressionScope),
                eventProperties.getSubject(),
                datacontenttype(eventProperties.getDatacontenttype()),
                dataschema(
                    eventProperties.getDataschema(),
                    startedTaskDescriptor,
                    input,
                    expressionScope
                ),
                data(eventProperties.getData(), startedTaskDescriptor, input, expressionScope),
                extensionContextAttributes(
                    eventProperties.getAdditionalProperties(),
                    startedTaskDescriptor,
                    input,
                    expressionScope
                )
            );
            workflowStreamClient.topic(cloudEventDescriptor.type()).publish(cloudEventDescriptor);
            return new ExecutionResult(context, input, FlowCommand.CONTINUE);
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

    private JsonNode data(
        EventData eventData,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventData == null) {
            return NullNode.getInstance();
        }
        return smartExpressions.evaluated(
            startedTaskDescriptor,
            eventData.get(),
            input,
            expressionScope
        );
    }

    private String datacontenttype(String datacontenttype) {
        if (datacontenttype == null) {
            return "application/json";
        }
        return datacontenttype;
    }

    private URI dataschema(
        EventDataschema eventDataschema,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventDataschema == null) {
            return null;
        }
        var expression = eventDataschema.getExpressionDataSchema();
        if (expression != null) {
            return URI.create(
                smartExpressions.asString(startedTaskDescriptor, expression, input, expressionScope)
            );
        }
        return uris.uri(startedTaskDescriptor, eventDataschema.getLiteralDataSchema(), input);
    }

    private Map<String, JsonNode> extensionContextAttributes(
        Map<String, Object> additionalProperties,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return additionalProperties
            .entrySet()
            .stream()
            .collect(
                Collectors.toMap(Map.Entry::getKey, entry ->
                    smartExpressions.evaluated(
                        startedTaskDescriptor,
                        entry.getValue(),
                        input,
                        expressionScope
                    )
                )
            );
    }

    private String id(String id) {
        if (id == null) {
            return UUID.randomUUID().toString();
        }
        return id;
    }

    private URI source(
        EventSource eventSource,
        SpecificationWorkflowId specificationWorkflowId,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventSource == null) {
            return URI.create(
                "/%s/%s/%s".formatted(
                    specificationWorkflowId.namespace(),
                    specificationWorkflowId.name(),
                    specificationWorkflowId.version()
                )
            );
        }
        var expression = eventSource.getRuntimeExpression();
        if (expression != null) {
            return URI.create(
                smartExpressions.asString(startedTaskDescriptor, expression, input, expressionScope)
            );
        }
        return uris.uri(startedTaskDescriptor, eventSource.getUriTemplate(), input);
    }

    private Instant time(
        EventTime eventTime,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventTime == null) {
            return Instant.now();
        }
        var expression = eventTime.getRuntimeExpression();
        if (expression != null) {
            return Instant.parse(
                smartExpressions.asString(startedTaskDescriptor, expression, input, expressionScope)
            );
        }
        return eventTime.getLiteralTime().toInstant();
    }
}
