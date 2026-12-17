package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import io.serverlessworkflow.api.types.*;
import io.temporal.activity.Activity;
import io.temporal.workflowstreams.WorkflowStreamClient;
import java.net.URI;
import java.time.Instant;
import java.util.UUID;

final class DefaultEmitActivity implements TaskExecution<EmitTask>, EmitActivity {

    private final TaskActivity<EmitTask> activity;
    private final SmartExpressions smartExpressions;
    private final Uris uris;

    DefaultEmitActivity(
        NoTimeoutPolicy noTimeoutPolicy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper,
        Uris uris
    ) {
        this.activity = new TaskActivity<>(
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
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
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
                CloudEventWorkflow.NAME
            )
        ) {
            var eventPropertiesPointer = startedTaskDescriptor
                .reference()
                .appendProperty("emit")
                .appendProperty("event")
                .appendProperty("with");
            var cloudEventDescriptor = new CloudEventDescriptor(
                "1.0",
                id(eventProperties.getId()),
                source(
                    eventProperties.getSource(),
                    eventPropertiesPointer.appendProperty("source"),
                    input,
                    expressionScope
                ),
                eventProperties.getType(),
                time(
                    eventProperties.getTime(),
                    eventPropertiesPointer.appendProperty("time"),
                    input,
                    expressionScope
                ),
                eventProperties.getSubject(),
                datacontenttype(eventProperties.getDatacontenttype()),
                dataschema(
                    eventProperties.getDataschema(),
                    eventPropertiesPointer.appendProperty("dataschema"),
                    input,
                    expressionScope
                ),
                data(
                    eventProperties.getData(),
                    eventPropertiesPointer.appendProperty("data"),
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
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return activity.executionResult(context, notStartedTaskDescriptor, expressionScope);
    }

    private JsonNode data(
        EventData eventData,
        JsonPointer jsonPointer,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventData == null) {
            return NullNode.getInstance();
        }
        return smartExpressions.evaluated(jsonPointer, eventData.get(), input, expressionScope);
    }

    private String datacontenttype(String datacontenttype) {
        if (datacontenttype == null) {
            return "application/json";
        }
        return datacontenttype;
    }

    private URI dataschema(
        EventDataschema eventDataschema,
        JsonPointer jsonPointer,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventDataschema == null) {
            return null;
        }
        var expression = eventDataschema.getExpressionDataSchema();
        if (expression != null) {
            return URI.create(
                smartExpressions.asString(jsonPointer, expression, input, expressionScope)
            );
        }
        return uris.uri(jsonPointer, eventDataschema.getLiteralDataSchema(), input);
    }

    private String id(String id) {
        if (id == null) {
            return UUID.randomUUID().toString();
        }
        return id;
    }

    private URI source(
        EventSource eventSource,
        JsonPointer jsonPointer,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventSource == null) {
            return null; // todo /{namespace}/{name}/{version}
        }
        var expression = eventSource.getRuntimeExpression();
        if (expression != null) {
            return URI.create(
                smartExpressions.asString(jsonPointer, expression, input, expressionScope)
            );
        }
        return uris.uri(jsonPointer, eventSource.getUriTemplate(), input);
    }

    private Instant time(
        EventTime eventTime,
        JsonPointer jsonPointer,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (eventTime == null) {
            return Instant.now();
        }
        var expression = eventTime.getRuntimeExpression();
        if (expression != null) {
            return Instant.parse(
                smartExpressions.asString(jsonPointer, expression, input, expressionScope)
            );
        }
        return eventTime.getLiteralTime().toInstant();
    }
}
