package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.*;
import io.serverlessworkflow.api.types.Error;
import java.util.Map;

//todo check reusable references on startup
public record ReusableComponents(
    Map<String, Error> errors,
    Map<String, RetryPolicy> retryPolicies,
    Map<String, Timeout> timeouts,
    Map<String, Task> tasks,
    Map<String, Extension> extensions,
    Map<String, AuthenticationPolicyUnion> authenticationPolicies,
    Map<String, JsonNode> secrets
) {
    ReusableComponents withNoExtensions() {
        return new ReusableComponents(
            errors,
            retryPolicies,
            timeouts,
            tasks,
            Map.of(),
            authenticationPolicies,
            secrets
        );
    }
}
