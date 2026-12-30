package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import io.serverlessworkflow.types.Errors;
import java.net.URI;
import java.util.Locale;

record ErrorDescriptor(URI type, int status, JsonPointer instance, String title, String detail) {
    ErrorDescriptor(
        Errors.Standard standard,
        ReferencedDescriptor referencedDescriptor,
        String title,
        String detail
    ) {
        this(standard.uri(), standard.status(), referencedDescriptor.reference(), title, detail);
    }

    ErrorDescriptor(
        Standard standard,
        ReferencedDescriptor referencedDescriptor,
        String title,
        String detail
    ) {
        this(standard.uri(), 400, referencedDescriptor.reference(), title, detail);
    }

    ErrorDescriptor withInstance(JsonPointer instance) {
        return new ErrorDescriptor(type, status, instance, title, detail);
    }

    enum Standard {
        CONFIGURATION,
        EXPRESSION;

        URI uri() {
            return URI.create(
                "https://open-workflow-specification.org/spec/1.0.0/errors/" +
                    name().toLowerCase(Locale.ROOT)
            );
        }
    }
}
