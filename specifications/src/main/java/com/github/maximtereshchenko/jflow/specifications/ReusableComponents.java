package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.*;
import io.serverlessworkflow.api.types.Error;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

//todo check reusable references on startup
public record ReusableComponents(
    Map<String, Error> errors,
    Map<String, RetryPolicy> retryPolicies,
    Map<String, Timeout> timeouts,
    Map<String, Task> tasks,
    Map<String, Extension> extensions,
    Map<String, AuthenticationPolicyUnion> authenticationPolicies
) {
    static ReusableComponents from(Use use) {
        if (use == null) {
            return new ReusableComponents(
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of()
            );
        }
        return new ReusableComponents(
            errors(use),
            retryPolicies(use),
            timeouts(use),
            tasks(use),
            extensions(use),
            authenticationPolicies(use)
        );
    }

    private static Map<String, Error> errors(Use use) {
        var errors = use.getErrors();
        if (errors == null) {
            return Map.of();
        }
        return errors.getAdditionalProperties();
    }

    private static Map<String, RetryPolicy> retryPolicies(Use use) {
        var useRetries = use.getRetries();
        if (useRetries == null) {
            return Map.of();
        }
        return useRetries.getAdditionalProperties();
    }

    private static Map<String, Timeout> timeouts(Use use) {
        var useTimeouts = use.getTimeouts();
        if (useTimeouts == null) {
            return Map.of();
        }
        return useTimeouts.getAdditionalProperties();
    }

    private static Map<String, Task> tasks(Use use) {
        var useFunctions = use.getFunctions();
        if (useFunctions == null) {
            return Map.of();
        }
        return useFunctions.getAdditionalProperties();
    }

    private static Map<String, Extension> extensions(Use use) {
        return use
            .getExtensions()
            .stream()
            .collect(
                Collectors.toMap(
                    ExtensionItem::getName,
                    ExtensionItem::getExtension,
                    (first, _) -> first,
                    LinkedHashMap::new
                )
            );
    }

    private static Map<String, AuthenticationPolicyUnion> authenticationPolicies(Use use) {
        var authentications = use.getAuthentications();
        if (authentications == null) {
            return Map.of();
        }
        return authentications.getAdditionalProperties();
    }

    ReusableComponents withNoExtensions() {
        return new ReusableComponents(
            errors,
            retryPolicies,
            timeouts,
            tasks,
            Map.of(),
            authenticationPolicies
        );
    }
}
