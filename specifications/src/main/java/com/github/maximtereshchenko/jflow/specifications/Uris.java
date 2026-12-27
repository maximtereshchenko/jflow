package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.UriTemplate;
import java.net.URI;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;

final class Uris {

    private final ApplicationFailures applicationFailures;
    private final Pattern pattern = Pattern.compile("\\{(?<name>[^}]*)}");

    Uris(ApplicationFailures applicationFailures) {
        this.applicationFailures = applicationFailures;
    }

    URI uri(ReferencedDescriptor referencedDescriptor, UriTemplate uriTemplate, JsonNode input) {
        var literalUri = uriTemplate.getLiteralUri();
        if (literalUri != null) {
            return literalUri;
        }
        var literalUriTemplate = uriTemplate.getLiteralUriTemplate();
        return URI.create(
            pattern
                .matcher(literalUriTemplate)
                .replaceAll(matchResult ->
                    value(referencedDescriptor, literalUriTemplate, matchResult, input)
                )
        );
    }

    private String value(
        ReferencedDescriptor referencedDescriptor,
        String template,
        MatchResult matchResult,
        JsonNode input
    ) {
        var value = input.get(matchResult.group("name"));
        if (value == null || value.isNull()) {
            return "";
        }
        if (value.isTextual() || value.isNumber() || value.isBoolean()) {
            return value.asText();
        }
        throw applicationFailures.applicationFailure(
            new ErrorDescriptor(
                ErrorDescriptor.Standard.EXPRESSION,
                referencedDescriptor,
                "Invalid URI template",
                "Could not template URI '%s' with input:%n%s".formatted(
                    template,
                    input.toPrettyString()
                )
            )
        );
    }
}
