package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.Timeout;
import io.serverlessworkflow.types.Errors;
import io.temporal.failure.CanceledFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

final class Timeouts {

    private final Durations durations;
    private final ApplicationFailures applicationFailures;

    Timeouts(Durations durations, ApplicationFailures applicationFailures) {
        this.durations = durations;
        this.applicationFailures = applicationFailures;
    }

    <T> T execute(
        JsonPointer jsonPointer,
        Timeout timeout,
        JsonNode input,
        ExpressionScope expressionScope,
        Supplier<T> supplier
    ) {
        if (timeout == null) {
            return supplier.get();
        }
        return durations
            .duration(
                jsonPointer.appendProperty("after"),
                timeout.getAfter(),
                input,
                expressionScope
            )
            .map(duration -> execute(jsonPointer, supplier, duration))
            .orElseGet(supplier);
    }

    private <T> T execute(
        JsonPointer jsonPointer,
        Supplier<T> supplier,
        Duration timeout
    ) {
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
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.TIMEOUT,
                    jsonPointer,
                    "Operation timed out",
                    "Operation timed out after '%s'".formatted(timeout)
                ),
                e
            );
        }
        return reference.get();
    }
}
