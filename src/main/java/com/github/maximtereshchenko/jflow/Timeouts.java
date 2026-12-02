package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.Timeout;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.CanceledFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

final class Timeouts {

    private final Durations durations;

    Timeouts(Durations durations) {
        this.durations = durations;
    }

    <T> T execute(
        Timeout timeout,
        JsonNode input,
        ExpressionScope expressionScope,
        Supplier<T> supplier
    ) {
        if (timeout == null) {
            return supplier.get();
        }
        return durations
            .duration(timeout.getAfter(), input, expressionScope)
            .map(duration -> execute(supplier, duration))
            .orElseGet(supplier);
    }

    private <T> T execute(Supplier<T> supplier, Duration timeout) {
        var reference = new AtomicReference<T>();
        var scope = Workflow.newCancellationScope(() ->
            reference.set(supplier.get())
        );
        Workflow.newTimer(timeout).thenApply(_ -> {
            scope.cancel();
            return null;
        });
        try {
            scope.run();
        } catch (CanceledFailure e) {
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Task timed out after '%s'".formatted(timeout),
                ErrorCode.TIMEOUT,
                e
            );
        }
        return reference.get();
    }
}
