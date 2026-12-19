package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.Timeout;
import io.serverlessworkflow.types.Errors;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.CanceledFailure;
import io.temporal.failure.ChildWorkflowFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.Optional;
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
        ReusableComponents reusableComponents,
        ReferencedDescriptor referencedDescriptor,
        Timeout timeout,
        String reference,
        ExpressionScope expressionScope,
        Supplier<T> supplier
    ) {
        return timeout(reusableComponents, timeout, reference)
            .flatMap(policy ->
                durations
                    .duration(
                        referencedDescriptor,
                        policy.getAfter(),
                        referencedDescriptor.input(),
                        expressionScope
                    )
                    .map(duration -> execute(referencedDescriptor, supplier, duration))
            )
            .orElseGet(supplier);
    }

    private ApplicationFailure applicationFailure(
        ReferencedDescriptor referencedDescriptor,
        Duration duration,
        Throwable cause
    ) {
        return applicationFailures.applicationFailure(
            new ErrorDescriptor(
                Errors.TIMEOUT,
                referencedDescriptor,
                "Operation timed out",
                "Operation timed out after '%s'".formatted(duration)
            ),
            cause
        );
    }

    private <T> T execute(
        ReferencedDescriptor referencedDescriptor,
        Supplier<T> supplier,
        Duration timeout
    ) {
        var reference = new AtomicReference<T>();
        var scope = Workflow.newCancellationScope(() -> reference.set(supplier.get()));
        Workflow.newTimer(timeout).thenApply(_ -> {
            scope.cancel();
            return null;
        });
        try {
            scope.run();
        } catch (CanceledFailure e) {
            throw applicationFailure(referencedDescriptor, timeout, e);
        } catch (ChildWorkflowFailure e) {
            if (e.getCause() instanceof CanceledFailure) {
                throw applicationFailure(referencedDescriptor, timeout, e);
            }
            throw e;
        }
        return reference.get();
    }

    private Optional<Timeout> timeout(
        ReusableComponents reusableComponents,
        Timeout timeout,
        String reference
    ) {
        if (timeout != null) {
            return Optional.of(timeout);
        }
        if (reference != null) {
            return Optional.of(reusableComponents.timeouts().get(reference));
        }
        return Optional.empty();
    }
}
