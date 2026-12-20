package com.github.maximtereshchenko.jflow.specifications;

import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.TemporalFailure;
import java.util.function.Supplier;

final class ApplicationFailures {

    static final String TYPE = "SpecificationFailure";

    ApplicationFailure applicationFailure(ErrorDescriptor errorDescriptor) {
        return applicationFailure(errorDescriptor, null);
    }

    ApplicationFailure applicationFailure(ErrorDescriptor errorDescriptor, Throwable cause) {
        return ApplicationFailure.newBuilder()
            .setType(TYPE)
            .setNonRetryable(true)
            .setCause(cause)
            .setDetails(errorDescriptor)
            .build();
    }

    ExecutionResult unwrappingApplicationFailure(Supplier<ExecutionResult> supplier) {
        try {
            return supplier.get();
        } catch (TemporalFailure e) {
            for (var cause = e.getCause(); cause != null; cause = cause.getCause()) {
                if (
                    cause instanceof ApplicationFailure applicationFailure &&
                    applicationFailure.getType().equals(ApplicationFailures.TYPE)
                ) {
                    throw applicationFailure;
                }
            }
            throw e;
        }
    }
}
