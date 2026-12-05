package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.*;
import java.net.URI;

final class DefaultRaiseActivity
    implements TaskExecution<RaiseTask>, RaiseActivity
{

    private final TaskActivity<RaiseTask> activity;
    private final ApplicationFailures applicationFailures;
    private final SmartExpressions smartExpressions;
    private final Uris uris;

    DefaultRaiseActivity(
        NoTimeoutPolicy noTimeoutPolicy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
        ObjectMapper objectMapper,
        ApplicationFailures applicationFailures,
        Uris uris
    ) {
        this.activity = new TaskActivity<>(
            RaiseTask.class,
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
        this.applicationFailures = applicationFailures;
        this.uris = uris;
        this.smartExpressions = smartExpressions;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return activity.executionResult(
            context,
            notStartedTaskDescriptor,
            expressionScope
        );
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        RaiseTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var error = taskDefinition
            .getRaise()
            .getError()
            .getRaiseErrorDefinition();
        var reference = startedTaskDescriptor.reference();
        throw applicationFailures.applicationFailure(
            new ErrorDescriptor(
                type(
                    reference.appendProperty("type"),
                    error.getType(),
                    input,
                    expressionScope
                ),
                error.getStatus(),
                instance(
                    reference.appendProperty("instance"),
                    error.getInstance(),
                    input,
                    expressionScope
                ),
                title(
                    reference.appendProperty("title"),
                    error.getTitle(),
                    input,
                    expressionScope
                ),
                detail(
                    reference.appendProperty("details"),
                    error.getDetail(),
                    input,
                    expressionScope
                )
            )
        );
    }

    private String detail(
        JsonPointer jsonPointer,
        ErrorDetails errorDetails,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (errorDetails == null) {
            return null;
        }
        var literalErrorDetails = errorDetails.getLiteralErrorDetails();
        if (literalErrorDetails != null) {
            return literalErrorDetails;
        }
        return smartExpressions.asString(
            jsonPointer,
            errorDetails.getExpressionErrorDetails(),
            input,
            expressionScope
        );
    }

    private JsonPointer instance(
        JsonPointer jsonPointer,
        ErrorInstance errorInstance,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (errorInstance == null) {
            return null;
        }
        var literalErrorInstance = errorInstance.getLiteralErrorInstance();
        if (literalErrorInstance != null) {
            return JsonPointer.compile(literalErrorInstance);
        }
        return JsonPointer.compile(
            smartExpressions.asString(
                jsonPointer,
                errorInstance.getExpressionErrorInstance(),
                input,
                expressionScope
            )
        );
    }

    private String title(
        JsonPointer jsonPointer,
        ErrorTitle errorTitle,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (errorTitle == null) {
            return null;
        }
        var literalErrorTitle = errorTitle.getLiteralErrorTitle();
        if (literalErrorTitle != null) {
            return literalErrorTitle;
        }
        return smartExpressions.asString(
            jsonPointer,
            errorTitle.getExpressionErrorTitle(),
            input,
            expressionScope
        );
    }

    private URI type(
        JsonPointer jsonPointer,
        ErrorType errorType,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var literalErrorType = errorType.getLiteralErrorType();
        if (literalErrorType != null) {
            return uris.uri(jsonPointer, literalErrorType, input);
        }
        return URI.create(
            smartExpressions.asString(
                jsonPointer,
                errorType.getExpressionErrorType(),
                input,
                expressionScope
            )
        );
    }
}
