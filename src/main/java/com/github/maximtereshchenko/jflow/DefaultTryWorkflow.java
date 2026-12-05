package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.CatchErrors;
import io.serverlessworkflow.api.types.TryTask;
import io.serverlessworkflow.api.types.TryTaskCatch;
import io.temporal.failure.ApplicationFailure;
import java.util.Optional;

public final class DefaultTryWorkflow
    implements TaskExecution<TryTask>, TryWorkflow
{

    private final TaskActivity<TryTask> activity;
    private final MultiTaskWorkflow multiTaskWorkflow;
    private final AggregationPolicy aggregationPolicy;
    private final FlowDirectives flowDirectives;
    private final SmartExpressions smartExpressions;

    public DefaultTryWorkflow() {
        this.activity = new TaskActivity<>(
            TryTask.class,
            StartedTimestampSource.WORKFLOW_RUN,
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
            Dependencies.INSTANCE.waitActivity,
            Dependencies.INSTANCE.durations,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.activityOptions
        );
        this.aggregationPolicy =
            Dependencies.INSTANCE.lastExecutionResultAggregationPolicy;
        this.flowDirectives = Dependencies.INSTANCE.flowDirectives;
        this.smartExpressions = Dependencies.INSTANCE.smartExpressions;
    }

    private ExecutionResult executionResult(
        ApplicationFailure applicationFailure,
        JsonNode context,
        TryTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (!applicationFailure.getType().equals(ApplicationFailures.TYPE)) {
            throw applicationFailure;
        }
        var errorDescriptor = applicationFailure
            .getDetails()
            .get(ErrorDescriptor.class);
        var tryTaskCatch = taskDefinition.getCatch();
        var catchScope = expressionScope.with(
            name(tryTaskCatch.getAs()),
            errorDescriptor
        );
        if (
            !matches(
                startedTaskDescriptor.reference().appendProperty("catch"),
                errorDescriptor,
                tryTaskCatch,
                input,
                catchScope
            )
        ) {
            throw applicationFailure;
        }
        var executionResult = multiTaskWorkflow.executionResult(
            context,
            startedTaskDescriptor.reference(),
            JsonPointer.empty().appendProperty("catch").appendProperty("do"),
            startedTaskDescriptor.definition(),
            tryTaskCatch.getDo(),
            input,
            catchScope,
            aggregationPolicy
        );
        return new ExecutionResult(
            executionResult.context(),
            executionResult.output(),
            flowDirectives.propagated(
                executionResult.flowDirective(),
                tryTaskCatch.getThen()
            )
        );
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
        TryTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        try {
            return multiTaskWorkflow.executionResult(
                context,
                startedTaskDescriptor.reference(),
                JsonPointer.empty().appendProperty("try"),
                startedTaskDescriptor.definition(),
                taskDefinition.getTry(),
                input,
                expressionScope,
                aggregationPolicy
            );
        } catch (ApplicationFailure e) {
            return executionResult(
                e,
                context,
                taskDefinition,
                startedTaskDescriptor,
                input,
                expressionScope
            );
        }
    }

    private boolean matches(
        ErrorDescriptor errorDescriptor,
        CatchErrors catchErrors
    ) {
        if (catchErrors == null) {
            return true;
        }
        var errorFilter = catchErrors.getWith();
        if (errorFilter == null) {
            return true;
        }
        var status = errorFilter.getStatus();
        return (
            matches(errorFilter.getType(), errorDescriptor.type().toString()) &&
            (status == 0 || errorDescriptor.status() == status) &&
            matches(errorFilter.getInstance(), errorDescriptor.instance()) &&
            matches(errorFilter.getTitle(), errorDescriptor.title()) &&
            matches(errorFilter.getDetail(), errorDescriptor.detail())
        );
    }

    private boolean matches(
        JsonPointer jsonPointer,
        ErrorDescriptor errorDescriptor,
        TryTaskCatch tryTaskCatch,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return (
            matches(errorDescriptor, tryTaskCatch.getErrors()) &&
            matches(
                jsonPointer.appendProperty("when"),
                tryTaskCatch.getWhen(),
                input,
                expressionScope
            ).orElse(Boolean.TRUE) &&
            !matches(
                jsonPointer.appendProperty("exceptWhen"),
                tryTaskCatch.getExceptWhen(),
                input,
                expressionScope
            ).orElse(Boolean.FALSE)
        );
    }

    private Optional<Boolean> matches(
        JsonPointer jsonPointer,
        String expression,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (expression == null) {
            return Optional.empty();
        }
        return Optional.of(
            smartExpressions.asBoolean(
                jsonPointer,
                expression,
                input,
                expressionScope
            )
        );
    }

    private boolean matches(String expected, JsonPointer instance) {
        if (expected == null) {
            return true;
        }
        if (instance == null) {
            return false;
        }
        return expected.equals(instance.toString());
    }

    private boolean matches(String expected, String actual) {
        if (expected == null) {
            return true;
        }
        return expected.equals(actual);
    }

    private String name(String original) {
        if (original == null) {
            return "error";
        }
        return original;
    }
}
