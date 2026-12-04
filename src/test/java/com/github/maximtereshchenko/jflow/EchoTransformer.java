package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.extension.ResponseDefinitionTransformerV2;
import com.github.tomakehurst.wiremock.http.MultiValue;
import com.github.tomakehurst.wiremock.http.ResponseDefinition;
import com.github.tomakehurst.wiremock.stubbing.ServeEvent;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.stream.Collectors;

public final class EchoTransformer implements ResponseDefinitionTransformerV2 {

    record Body(
        String method,
        String url,
        Map<String, String> headers,
        String body
    ) {}

    @Override
    public boolean applyGlobally() {
        return false;
    }

    @Override
    public String getName() {
        return "echo";
    }

    @Override
    public ResponseDefinition transform(ServeEvent serveEvent) {
        try {
            var request = serveEvent.getRequest();
            return ResponseDefinitionBuilder.like(
                serveEvent.getResponseDefinition()
            )
                .withBody(
                    Dependencies.INSTANCE.objectMapper.writeValueAsString(
                        new Body(
                            request.getMethod().getName(),
                            request.getUrl(),
                            request
                                .getHeaders()
                                .all()
                                .stream()
                                .filter(httpHeader ->
                                    httpHeader.key().startsWith("x-")
                                )
                                .collect(
                                    Collectors.toMap(
                                        MultiValue::key,
                                        MultiValue::firstValue
                                    )
                                ),
                            request.getBodyAsString()
                        )
                    )
                )
                .build();
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
