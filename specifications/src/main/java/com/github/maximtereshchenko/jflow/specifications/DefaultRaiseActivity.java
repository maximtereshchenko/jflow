package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.*;
import io.serverlessworkflow.api.types.Error;
import java.net.URI;

final class DefaultRaiseActivity implements TaskExecutionStrategy<RaiseTask>, RaiseActivity {

    private final TaskExecution<RaiseTask> taskExecution;
    private final SmartExpressions smartExpressions;
    private final ApplicationFailures applicationFailures;
    private final Uris uris;

    DefaultRaiseActivity(
        NoTimeoutPolicy noTimeoutPolicy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper,
        Uris uris
    ) {
        this.taskExecution = new TaskExecution<>(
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

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        RaiseTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        throw applicationFailures.applicationFailure(
            errorDescriptor(
                startedTaskDescriptor,
                input,
                expressionScope,
                error(reusableComponents, taskDefinition)
            )
        );
    }

    private String detail(
        StartedTaskDescriptor startedTaskDescriptor,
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
            startedTaskDescriptor,
            errorDetails.getExpressionErrorDetails(),
            input,
            expressionScope
        );
    }

    private Error error(ReusableComponents reusableComponents, RaiseTask taskDefinition) {
        var raiseTaskError = taskDefinition.getRaise().getError();
        var error = raiseTaskError.getRaiseErrorDefinition();
        if (error != null) {
            return error;
        }
        return reusableComponents.errors().get(raiseTaskError.getRaiseErrorReference());
    }

    private ErrorDescriptor errorDescriptor(
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope,
        Error error
    ) {
        return new ErrorDescriptor(
            type(startedTaskDescriptor, error.getType(), input, expressionScope),
            error.getStatus(),
            instance(startedTaskDescriptor, error.getInstance(), input, expressionScope),
            title(startedTaskDescriptor, error.getTitle(), input, expressionScope),
            detail(startedTaskDescriptor, error.getDetail(), input, expressionScope)
        );
    }

    private JsonPointer instance(
        StartedTaskDescriptor startedTaskDescriptor,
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
                startedTaskDescriptor,
                errorInstance.getExpressionErrorInstance(),
                input,
                expressionScope
            )
        );
    }

    private String title(
        StartedTaskDescriptor startedTaskDescriptor,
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
            startedTaskDescriptor,
            errorTitle.getExpressionErrorTitle(),
            input,
            expressionScope
        );
    }

    private URI type(
        StartedTaskDescriptor startedTaskDescriptor,
        ErrorType errorType,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var literalErrorType = errorType.getLiteralErrorType();
        if (literalErrorType != null) {
            return uris.uri(startedTaskDescriptor, literalErrorType, input);
        }
        return URI.create(
            smartExpressions.asString(
                startedTaskDescriptor,
                errorType.getExpressionErrorType(),
                input,
                expressionScope
            )
        );
    }
}
