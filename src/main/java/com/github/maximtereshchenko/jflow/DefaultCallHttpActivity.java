package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.*;
import io.serverlessworkflow.types.Errors;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

final class DefaultCallHttpActivity
    implements TaskExecution<CallHTTP>, CallHttpActivity
{

    private final TaskActivity<CallHTTP> activity;
    private final ApplicationFailures applicationFailures;
    private final ObjectMapper objectMapper;
    private final SmartExpressions smartExpressions;
    private final Uris uris;

    DefaultCallHttpActivity(
        NoTimeoutPolicy noTimeoutPolicy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
        ApplicationFailures applicationFailures,
        ObjectMapper objectMapper,
        Uris uris
    ) {
        this.activity = new TaskActivity<>(
            CallHTTP.class,
            StartedTimestampSource.ACTIVITY,
            noTimeoutPolicy,
            this,
            smartExpressions,
            transformation,
            validation,
            flowDirectives,
            applicationFailures,
            objectMapper
        );
        this.smartExpressions = smartExpressions;
        this.uris = uris;
        this.applicationFailures = applicationFailures;
        this.objectMapper = objectMapper;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        CallHTTP taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var httpArguments = taskDefinition.getWith();
        var httpRequest = httpRequest(
            startedTaskDescriptor.reference().appendProperty("with"),
            httpArguments,
            input,
            expressionScope
        );
        var httpResponse = httpResponse(
            startedTaskDescriptor.reference(),
            httpRequest,
            httpArguments
        );
        if (
            httpResponse.statusCode() < 200 || httpResponse.statusCode() > 299
        ) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.COMMUNICATION,
                    startedTaskDescriptor.reference(),
                    "Request failed",
                    "Request '%s' failed with response '%s'".formatted(
                        httpRequest,
                        httpResponse
                    )
                )
            );
        }
        return executionResult(
            startedTaskDescriptor.reference(),
            context,
            httpArguments,
            httpResponse,
            httpRequest
        );
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        return activity.executionResult(
            context,
            notStartedTaskDescriptor,
            expressionScope
        );
    }

    private JsonNode base64Encoded(HttpResponse<byte[]> httpResponse) {
        return objectMapper.valueToTree(
            Base64.getEncoder().encodeToString(httpResponse.body())
        );
    }

    private String baseUri(
        JsonPointer jsonPointer,
        Endpoint endpoint,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return switch (endpoint.get()) {
            case String expression -> smartExpressions.asString(
                jsonPointer,
                expression,
                input,
                expressionScope
            );
            case UriTemplate uriTemplate -> uris.uri(
                jsonPointer,
                uriTemplate,
                input
            ).toString();
            case EndpointConfiguration endpointConfiguration -> baseUri(
                jsonPointer.appendProperty("uri"),
                endpointConfiguration.getUri(),
                input,
                expressionScope
            );
            default -> throw new IllegalStateException();
        };
    }

    private String baseUri(
        JsonPointer jsonPointer,
        EndpointUri endpointUri,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var expression = endpointUri.getExpressionEndpointURI();
        if (expression != null) {
            return smartExpressions.asString(
                jsonPointer,
                expression,
                input,
                expressionScope
            );
        }
        return uris
            .uri(jsonPointer, endpointUri.getLiteralEndpointURI(), input)
            .toString();
    }

    private byte[] body(
        JsonPointer jsonPointer,
        Object body,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (body == null) {
            return new byte[0];
        }
        var jsonNode = smartExpressions.evaluated(
            jsonPointer,
            body,
            input,
            expressionScope
        );
        try {
            return objectMapper.writeValueAsBytes(jsonNode);
        } catch (IOException e) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.RUNTIME,
                    jsonPointer,
                    "Serialization failed",
                    "Could not write request body:%n%s".formatted(
                        jsonNode.toPrettyString()
                    )
                ),
                e
            );
        }
    }

    private ApplicationFailure connectionFailure(
        JsonPointer jsonPointer,
        HttpRequest httpRequest,
        Exception cause
    ) {
        return applicationFailures.applicationFailure(
            new ErrorDescriptor(
                Errors.COMMUNICATION,
                jsonPointer,
                "Connection failed",
                "Request '%s' failed".formatted(httpRequest)
            ),
            cause
        );
    }

    private JsonNode content(
        JsonPointer jsonPointer,
        HttpResponse<byte[]> httpResponse
    ) {
        if (isJson(httpResponse)) {
            try {
                return objectMapper.readTree(httpResponse.body());
            } catch (IOException e) {
                throw applicationFailures.applicationFailure(
                    new ErrorDescriptor(
                        Errors.RUNTIME,
                        jsonPointer,
                        "Deserialization failed",
                        "Could not read response body"
                    ),
                    e
                );
            }
        }
        return base64Encoded(httpResponse);
    }

    private String encoded(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private ExecutionResult executionResult(
        JsonPointer jsonPointer,
        JsonNode context,
        HTTPArguments httpArguments,
        HttpResponse<byte[]> httpResponse,
        HttpRequest httpRequest
    ) {
        return new ExecutionResult(
            context,
            switch (httpArguments.getOutput()) {
                case RAW -> base64Encoded(httpResponse);
                case CONTENT -> content(jsonPointer, httpResponse);
                case RESPONSE -> objectMapper.valueToTree(
                    httpResponseDescriptor(
                        jsonPointer,
                        httpRequestDescriptor(httpRequest),
                        httpResponse
                    )
                );
                case null -> content(jsonPointer, httpResponse);
            },
            FlowCommand.CONTINUE
        );
    }

    private Map<String, String> headers(HttpHeaders httpHeaders) {
        return httpHeaders
            .map()
            .entrySet()
            .stream()
            .collect(
                Collectors.toMap(Map.Entry::getKey, entry ->
                    entry.getValue().getFirst()
                )
            );
    }

    private Optional<String[]> headers(
        JsonPointer jsonPointer,
        Headers headers,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (headers == null) {
            return Optional.empty();
        }
        var expression = headers.getRuntimeExpression();
        if (expression != null) {
            return headers(
                smartExpressions.asMap(
                    jsonPointer,
                    expression,
                    input,
                    expressionScope
                )
            );
        }
        return headers(
            headers
                .getHTTPHeaders()
                .getAdditionalProperties()
                .entrySet()
                .stream()
                .collect(
                    Collectors.toMap(Map.Entry::getKey, entry ->
                        smartExpressions.asString(
                            jsonPointer.appendProperty(entry.getKey()),
                            entry.getValue(),
                            input,
                            expressionScope
                        )
                    )
                )
        );
    }

    private Optional<String[]> headers(Map<String, String> headers) {
        return Optional.of(
            headers
                .entrySet()
                .stream()
                .flatMap(entry -> Stream.of(entry.getKey(), entry.getValue()))
                .toArray(String[]::new)
        );
    }

    private HttpClient httpClient(HTTPArguments httpArguments) {
        return HttpClient.newBuilder()
            .followRedirects(redirectPolicy(httpArguments))
            .build();
    }

    private HttpRequest httpRequest(
        JsonPointer jsonPointer,
        HTTPArguments httpArguments,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var builder = HttpRequest.newBuilder()
            .method(
                httpArguments.getMethod(),
                HttpRequest.BodyPublishers.ofByteArray(
                    body(
                        jsonPointer.appendProperty("body"),
                        httpArguments.getBody(),
                        input,
                        expressionScope
                    )
                )
            )
            .uri(uri(jsonPointer, httpArguments, input, expressionScope));
        return headers(
            jsonPointer.appendProperty("headers"),
            httpArguments.getHeaders(),
            input,
            expressionScope
        )
            .map(builder::headers)
            .orElse(builder)
            .build();
    }

    private HttpRequestDescriptor httpRequestDescriptor(
        HttpRequest httpRequest
    ) {
        return new HttpRequestDescriptor(
            httpRequest.method(),
            httpRequest.uri(),
            headers(httpRequest.headers())
        );
    }

    private HttpResponse<byte[]> httpResponse(
        JsonPointer jsonPointer,
        HttpRequest httpRequest,
        HTTPArguments httpArguments
    ) {
        try (var httpClient = httpClient(httpArguments)) {
            return httpClient.send(
                httpRequest,
                HttpResponse.BodyHandlers.ofByteArray()
            );
        } catch (IOException e) {
            throw connectionFailure(jsonPointer, httpRequest, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw connectionFailure(jsonPointer, httpRequest, e);
        }
    }

    private HttpResponseDescriptor httpResponseDescriptor(
        JsonPointer jsonPointer,
        HttpRequestDescriptor httpRequestDescriptor,
        HttpResponse<byte[]> httpResponse
    ) {
        return new HttpResponseDescriptor(
            httpRequestDescriptor,
            httpResponse.statusCode(),
            headers(httpResponse.headers()),
            content(jsonPointer, httpResponse)
        );
    }

    private boolean isJson(HttpResponse<byte[]> httpResponse) {
        return httpResponse
            .headers()
            .firstValue("content-type")
            .map(header -> header.contains("application/json"))
            .orElse(Boolean.FALSE);
    }

    private Optional<String> query(
        JsonPointer jsonPointer,
        Query query,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        if (query == null) {
            return Optional.empty();
        }
        var expression = query.getRuntimeExpression();
        if (expression != null) {
            return Optional.of(
                smartExpressions.asString(
                    jsonPointer,
                    expression,
                    input,
                    expressionScope
                )
            );
        }
        return Optional.of(
            query
                .getHTTPQuery()
                .getAdditionalProperties()
                .entrySet()
                .stream()
                .map(parameter ->
                    "%s=%s".formatted(
                        encoded(parameter.getKey()),
                        encoded(
                            smartExpressions.asString(
                                jsonPointer.appendProperty(parameter.getKey()),
                                parameter.getValue(),
                                input,
                                expressionScope
                            )
                        )
                    )
                )
                .collect(Collectors.joining("&"))
        );
    }

    private HttpClient.Redirect redirectPolicy(HTTPArguments httpArguments) {
        if (httpArguments.isRedirect()) {
            return HttpClient.Redirect.ALWAYS;
        }
        return HttpClient.Redirect.NEVER;
    }

    private URI uri(
        JsonPointer jsonPointer,
        HTTPArguments httpArguments,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var baseUri = baseUri(
            jsonPointer.appendProperty("endpoint"),
            httpArguments.getEndpoint(),
            input,
            expressionScope
        );
        return URI.create(
            query(
                jsonPointer.appendProperty("query"),
                httpArguments.getQuery(),
                input,
                expressionScope
            )
                .map(queryString -> "%s?%s".formatted(baseUri, queryString))
                .orElse(baseUri)
        );
    }
}
