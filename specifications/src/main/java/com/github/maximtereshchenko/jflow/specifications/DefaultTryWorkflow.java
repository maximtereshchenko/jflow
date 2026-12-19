package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.*;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.Optional;
import java.util.Random;
import java.util.stream.IntStream;

public final class DefaultTryWorkflow implements TaskExecutionStrategy<TryTask>, TryWorkflow {

    private final TaskExecution<TryTask> taskExecution;
    private final AggregationPolicy aggregationPolicy;
    private final ApplicationFailures applicationFailures;
    private final Durations durations;
    private final FlowDirectives flowDirectives;
    private final MultiTaskWorkflow multiTaskWorkflow;
    private final Random random;
    private final SmartExpressions smartExpressions;

    public DefaultTryWorkflow() {
        this.taskExecution = new TaskExecution<>(
            TryTask.class,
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
        this.flowDirectives = Dependencies.INSTANCE.flowDirectives;
        this.smartExpressions = Dependencies.INSTANCE.smartExpressions;
        this.durations = Dependencies.INSTANCE.durations;
        this.applicationFailures = Dependencies.INSTANCE.applicationFailures;
        this.random = Workflow.newRandom();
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
        TryTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var tryTaskCatch = taskDefinition.getCatch();
        var index = 0;
        while (true) {
            try {
                return multiTaskWorkflow.executionResult(
                    context,
                    startedTaskDescriptor.reference(),
                    JsonPointer.empty().appendProperty("try"),
                    specificationWorkflowId,
                    reusableComponents,
                    startedTaskDescriptor.definition(),
                    taskDefinition.getTry(),
                    input,
                    expressionScope,
                    aggregationPolicy
                );
            } catch (ApplicationFailure e) {
                if (!e.getType().equals(ApplicationFailures.TYPE)) {
                    throw e;
                }
                var errorDescriptor = e.getDetails().get(ErrorDescriptor.class);
                var catchScope = expressionScope.with(name(tryTaskCatch.getAs()), errorDescriptor);
                if (
                    !matches(
                        startedTaskDescriptor,
                        errorDescriptor,
                        tryTaskCatch,
                        input,
                        catchScope
                    )
                ) {
                    throw e;
                }
                var taskItems = tryTaskCatch.getDo();
                var retryPolicyOptional = retryPolicy(reusableComponents, tryTaskCatch.getRetry());
                if (retryPolicyOptional.isEmpty() && taskItems.isEmpty()) {
                    return new ExecutionResult(context, input, FlowCommand.CONTINUE);
                } else if (
                    retryPolicyOptional.isPresent() &&
                    shouldRetry(
                        startedTaskDescriptor,
                        retryPolicyOptional.orElseThrow(),
                        input,
                        catchScope
                    ) &&
                    index < retryLimit(retryPolicyOptional.orElseThrow()) - 1 &&
                    !maximumDurationLimitReached(
                        startedTaskDescriptor,
                        retryPolicyOptional.orElseThrow(),
                        index,
                        input,
                        catchScope
                    )
                ) {
                    Workflow.sleep(
                        duration(
                            startedTaskDescriptor,
                            retryPolicyOptional.orElseThrow(),
                            index,
                            input,
                            catchScope
                        )
                    );
                    index++;
                } else if (taskItems.isEmpty()) {
                    throw e;
                } else {
                    var executionResult = multiTaskWorkflow.executionResult(
                        context,
                        startedTaskDescriptor.reference(),
                        JsonPointer.empty().appendProperty("catch").appendProperty("do"),
                        specificationWorkflowId,
                        reusableComponents,
                        startedTaskDescriptor.definition(),
                        taskItems,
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
            }
        }
    }

    private Optional<Duration> attemptDurationLimit(
        StartedTaskDescriptor startedTaskDescriptor,
        RetryLimit retryLimit,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (retryLimit == null) {
            return Optional.empty();
        }
        var retryLimitAttempt = retryLimit.getAttempt();
        if (retryLimitAttempt == null) {
            return Optional.empty();
        }
        return durations.duration(
            startedTaskDescriptor,
            retryLimitAttempt.getDuration(),
            input,
            expressionScope
        );
    }

    private int coefficient(RetryBackoff retryBackoff, int index) {
        if (retryBackoff == null) {
            return 1;
        }
        if (retryBackoff.getConstantBackoff() != null) {
            return 1;
        }
        if (retryBackoff.getLinearBackoff() != null) {
            return index + 1;
        }
        return Math.powExact(2, index);
    }

    private Duration duration(
        StartedTaskDescriptor startedTaskDescriptor,
        RetryPolicy retryPolicy,
        int index,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var calculated = durations
            .duration(startedTaskDescriptor, retryPolicy.getDelay(), input, expressionScope)
            .orElse(Duration.ofSeconds(2))
            .plus(jitter(startedTaskDescriptor, retryPolicy.getJitter(), input, expressionScope))
            .multipliedBy(coefficient(retryPolicy.getBackoff(), index));
        return attemptDurationLimit(
            startedTaskDescriptor,
            retryPolicy.getLimit(),
            input,
            expressionScope
        )
            .filter(attemptDurationLimit -> attemptDurationLimit.compareTo(calculated) < 0)
            .orElse(calculated);
    }

    private Duration jitter(
        StartedTaskDescriptor startedTaskDescriptor,
        RetryPolicyJitter retryPolicyJitter,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (retryPolicyJitter == null) {
            return Duration.ZERO;
        }
        var from = durations
            .duration(startedTaskDescriptor, retryPolicyJitter.getFrom(), input, expressionScope)
            .orElseThrow();
        var to = durations
            .duration(startedTaskDescriptor, retryPolicyJitter.getTo(), input, expressionScope)
            .orElseThrow();
        if (from.compareTo(to) > 0) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    ErrorDescriptor.Standard.CONFIGURATION,
                    startedTaskDescriptor,
                    "Invalid jitter interval",
                    "Jitter from duration '%s' is greater than to duration '%s'".formatted(from, to)
                )
            );
        }
        return Duration.ofMillis(random.nextLong(from.toMillis(), to.toMillis()));
    }

    private boolean matches(ErrorDescriptor errorDescriptor, CatchErrors catchErrors) {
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
        StartedTaskDescriptor startedTaskDescriptor,
        ErrorDescriptor errorDescriptor,
        TryTaskCatch tryTaskCatch,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return (
            matches(errorDescriptor, tryTaskCatch.getErrors()) &&
            matches(startedTaskDescriptor, tryTaskCatch.getWhen(), input, expressionScope).orElse(
                Boolean.TRUE
            ) &&
            !matches(
                startedTaskDescriptor,
                tryTaskCatch.getExceptWhen(),
                input,
                expressionScope
            ).orElse(Boolean.FALSE)
        );
    }

    private Optional<Boolean> matches(
        StartedTaskDescriptor startedTaskDescriptor,
        String expression,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (expression == null) {
            return Optional.empty();
        }
        return Optional.of(
            smartExpressions.asBoolean(startedTaskDescriptor, expression, input, expressionScope)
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

    private boolean maximumDurationLimitReached(
        StartedTaskDescriptor startedTaskDescriptor,
        RetryPolicy retryPolicy,
        int index,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var retryPolicyLimit = retryPolicy.getLimit();
        if (retryPolicyLimit == null) {
            return false;
        }
        return IntStream.range(0, index)
            .mapToObj(attempt ->
                duration(startedTaskDescriptor, retryPolicy, attempt, input, expressionScope)
            )
            .reduce(Duration::plus)
            .flatMap(duration ->
                durations
                    .duration(
                        startedTaskDescriptor,
                        retryPolicyLimit.getDuration(),
                        input,
                        expressionScope
                    )
                    .map(limit -> duration.compareTo(limit) >= 0)
            )
            .orElse(Boolean.FALSE);
    }

    private String name(String original) {
        if (original == null) {
            return "error";
        }
        return original;
    }

    private int retryLimit(RetryPolicy retryPolicy) {
        var retryLimit = retryPolicy.getLimit();
        if (retryLimit == null) {
            return Integer.MAX_VALUE;
        }
        var retryLimitAttempt = retryLimit.getAttempt();
        if (retryLimitAttempt == null) {
            return Integer.MAX_VALUE;
        }
        var count = retryLimitAttempt.getCount();
        if (count == 0) {
            return Integer.MAX_VALUE;
        }
        return count;
    }

    private Optional<RetryPolicy> retryPolicy(ReusableComponents reusableComponents, Retry retry) {
        if (retry == null) {
            return Optional.empty();
        }
        var retryPolicy = retry.getRetryPolicyDefinition();
        if (retryPolicy != null) {
            return Optional.of(retryPolicy);
        }
        return Optional.of(reusableComponents.retryPolicies().get(retry.getRetryPolicyReference()));
    }

    private boolean shouldRetry(
        StartedTaskDescriptor startedTaskDescriptor,
        RetryPolicy retryPolicy,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return (
            matches(startedTaskDescriptor, retryPolicy.getWhen(), input, expressionScope).orElse(
                Boolean.TRUE
            ) &&
            !matches(
                startedTaskDescriptor,
                retryPolicy.getExceptWhen(),
                input,
                expressionScope
            ).orElse(Boolean.FALSE)
        );
    }
}
