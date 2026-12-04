package com.github.maximtereshchenko.jflow;

import io.temporal.failure.ApplicationFailure;

final class ApplicationFailures {

    ApplicationFailure applicationFailure(ErrorDescriptor errorDescriptor) {
        return applicationFailure(errorDescriptor, null);
    }

    ApplicationFailure applicationFailure(
        ErrorDescriptor errorDescriptor,
        Throwable cause
    ) {
        return ApplicationFailure.newBuilder()
            .setType("SpecificationFailure")
            .setNonRetryable(true)
            .setCause(cause)
            .setDetails(errorDescriptor)
            .build();
    }
}
