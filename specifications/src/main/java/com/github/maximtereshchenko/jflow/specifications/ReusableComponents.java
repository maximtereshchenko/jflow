package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.Error;
import io.serverlessworkflow.api.types.Use;
import java.util.Map;

//todo check reusable references on startup
public record ReusableComponents(Map<String, Error> errors) {
    ReusableComponents(Use use) {
        this(errors(use));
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
}
