package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.*;
import io.serverlessworkflow.api.types.Error;
import java.net.URI;

final class DefaultRaiseActivity
    implements TaskExecution<RaiseTask>, RaiseActivity
{

    private final TaskActivity<RaiseTask> activity;
    private final ApplicationFailures applicationFailures;
    private final Uris uris;
    private final SmartExpressions smartExpressions;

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
        throw applicationFailures.applicationFailure(
            new ErrorDescriptor(
                type(error, input, expressionScope),
                error.getStatus(),
                instance(error.getInstance(), input, expressionScope),
                title(error.getTitle(), input, expressionScope),
                detail(error.getDetail(), input, expressionScope)
            )
        );
    }

    private String detail(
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
            errorDetails.getExpressionErrorDetails(),
            input,
            expressionScope
        );
    }

    private String title(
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
            errorTitle.getExpressionErrorTitle(),
            input,
            expressionScope
        );
    }

    private JsonPointer instance(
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
                errorInstance.getExpressionErrorInstance(),
                input,
                expressionScope
            )
        );
    }

    private URI type(
        Error error,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var type = error.getType();
        var literalErrorType = type.getLiteralErrorType();
        if (literalErrorType != null) {
            return uris.uri(literalErrorType, input);
        }
        return URI.create(
            smartExpressions.asString(
                type.getExpressionErrorType(),
                input,
                expressionScope
            )
        );
    }
}
