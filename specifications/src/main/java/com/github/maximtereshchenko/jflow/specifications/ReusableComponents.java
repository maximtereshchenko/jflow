package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.Error;
import io.serverlessworkflow.api.types.RetryPolicy;
import io.serverlessworkflow.api.types.Use;
import java.util.Map;

//todo check reusable references on startup
public record ReusableComponents(
    Map<String, Error> errors,
    Map<String, RetryPolicy> retryPolicies
) {
    ReusableComponents(Use use) {
        this(errors(use), retryPolicies(use));
    }

    private static Map<String, Error> errors(Use use) {
        if (use == null) {
            return Map.of();
        }
        var errors = use.getErrors();
        if (errors == null) {
            return Map.of();
        }
        return errors.getAdditionalProperties();
    }

    private static Map<String, RetryPolicy> retryPolicies(Use use) {
        if (use == null) {
            return Map.of();
        }
        var useRetries = use.getRetries();
        if (useRetries == null) {
            return Map.of();
        }
        return useRetries.getAdditionalProperties();
    }
}
