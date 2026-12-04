package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.*;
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
    private final SmartExpressions smartExpressions;
    private final ObjectMapper objectMapper;
    private final Uris uris;

    DefaultCallHttpActivity(
        NoTimeoutPolicy noTimeoutPolicy,
        SmartExpressions smartExpressions,
        Transformation transformation,
        Validation validation,
        FlowDirectives flowDirectives,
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
            objectMapper
        );
        this.smartExpressions = smartExpressions;
        this.objectMapper = objectMapper;
        this.uris = uris;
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

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        CallHTTP taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        try {
            var httpArguments = taskDefinition.getWith();
            var httpRequest = httpRequest(
                httpArguments,
                input,
                expressionScope
            );
            var httpResponse = httpResponse(httpRequest, httpArguments);
            if (
                httpResponse.statusCode() < 200 ||
                httpResponse.statusCode() > 299
            ) {
                throw ApplicationFailure.newNonRetryableFailure(
                    "Request '%s' failed with response '%s'".formatted(
                        httpRequest,
                        httpResponse
                    ),
                    ErrorCode.COMMUNICATION
                );
            }
            return executionResult(
                context,
                httpArguments,
                httpResponse,
                httpRequest
            );
        } catch (IOException e) {
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Could not write request body or read response body",
                ErrorCode.RUNTIME,
                e
            );
        }
    }

    private ExecutionResult executionResult(
        JsonNode context,
        HTTPArguments httpArguments,
        HttpResponse<byte[]> httpResponse,
        HttpRequest httpRequest
    ) throws IOException {
        return new ExecutionResult(
            context,
            switch (httpArguments.getOutput()) {
                case RAW -> base64Encoded(httpResponse);
                case CONTENT -> content(httpResponse);
                case RESPONSE -> objectMapper.valueToTree(
                    httpResponseDescriptor(
                        httpRequestDescriptor(httpRequest),
                        httpResponse
                    )
                );
                case null -> content(httpResponse);
            },
            FlowCommand.CONTINUE
        );
    }

    private HttpResponse<byte[]> httpResponse(
        HttpRequest httpRequest,
        HTTPArguments httpArguments
    ) {
        try (var httpClient = httpClient(httpArguments)) {
            return httpClient.send(
                httpRequest,
                HttpResponse.BodyHandlers.ofByteArray()
            );
        } catch (IOException e) {
            throw connectionFailure(httpRequest, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw connectionFailure(httpRequest, e);
        }
    }

    private ApplicationFailure connectionFailure(
        HttpRequest httpRequest,
        Exception cause
    ) {
        return ApplicationFailure.newNonRetryableFailureWithCause(
            "Request '%s' failed".formatted(httpRequest),
            ErrorCode.COMMUNICATION,
            cause
        );
    }

    private HttpClient httpClient(HTTPArguments httpArguments) {
        return HttpClient.newBuilder()
            .followRedirects(redirectPolicy(httpArguments))
            .build();
    }

    private HttpClient.Redirect redirectPolicy(HTTPArguments httpArguments) {
        if (httpArguments.isRedirect()) {
            return HttpClient.Redirect.ALWAYS;
        }
        return HttpClient.Redirect.NEVER;
    }

    private HttpResponseDescriptor httpResponseDescriptor(
        HttpRequestDescriptor httpRequestDescriptor,
        HttpResponse<byte[]> httpResponse
    ) throws IOException {
        return new HttpResponseDescriptor(
            httpRequestDescriptor,
            httpResponse.statusCode(),
            headers(httpResponse.headers()),
            content(httpResponse)
        );
    }

    private JsonNode base64Encoded(HttpResponse<byte[]> httpResponse) {
        return objectMapper.valueToTree(
            Base64.getEncoder().encodeToString(httpResponse.body())
        );
    }

    private JsonNode content(HttpResponse<byte[]> httpResponse)
        throws IOException {
        if (isJson(httpResponse)) {
            return objectMapper.readTree(httpResponse.body());
        }
        return base64Encoded(httpResponse);
    }

    private boolean isJson(HttpResponse<byte[]> httpResponse) {
        return httpResponse
            .headers()
            .firstValue("content-type")
            .map(header -> header.contains("application/json"))
            .orElse(Boolean.FALSE);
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

    private HttpRequest httpRequest(
        HTTPArguments httpArguments,
        JsonNode input,
        ExpressionScope expressionScope
    ) throws JsonProcessingException {
        var builder = HttpRequest.newBuilder()
            .method(
                httpArguments.getMethod(),
                HttpRequest.BodyPublishers.ofByteArray(
                    body(httpArguments.getBody(), input, expressionScope)
                )
            )
            .uri(
                uri(
                    httpArguments.getEndpoint(),
                    httpArguments.getQuery(),
                    input,
                    expressionScope
                )
            );
        return headers(httpArguments.getHeaders(), input, expressionScope)
            .map(builder::headers)
            .orElse(builder)
            .build();
    }

    private byte[] body(
        Object body,
        JsonNode input,
        ExpressionScope expressionScope
    ) throws JsonProcessingException {
        if (body == null) {
            return new byte[0];
        }
        return objectMapper.writeValueAsBytes(
            smartExpressions.evaluated(body, input, expressionScope)
        );
    }

    private Optional<String[]> headers(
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
                smartExpressions.asMap(expression, input, expressionScope)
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

    private URI uri(
        Endpoint endpoint,
        Query query,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var baseUri = baseUri(endpoint, input, expressionScope);
        return URI.create(
            query(query, input, expressionScope)
                .map(queryString -> "%s?%s".formatted(baseUri, queryString))
                .orElse(baseUri)
        );
    }

    private Optional<String> query(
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
                smartExpressions.asString(expression, input, expressionScope)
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

    private String baseUri(
        Endpoint endpoint,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return switch (endpoint.get()) {
            case String expression -> smartExpressions.asString(
                expression,
                input,
                expressionScope
            );
            case UriTemplate uriTemplate -> baseUri(uriTemplate, input);
            case EndpointConfiguration endpointConfiguration -> baseUri(
                endpointConfiguration.getUri(),
                input,
                expressionScope
            );
            default -> throw new IllegalStateException();
        };
    }

    private String baseUri(
        EndpointUri endpointUri,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var expression = endpointUri.getExpressionEndpointURI();
        if (expression != null) {
            return smartExpressions.asString(
                expression,
                input,
                expressionScope
            );
        }
        return baseUri(endpointUri.getLiteralEndpointURI(), input);
    }

    private String baseUri(UriTemplate uriTemplate, JsonNode input) {
        var literalUri = uriTemplate.getLiteralUri();
        if (literalUri != null) {
            return literalUri.toString();
        }
        return uris.uri(uriTemplate.getLiteralUriTemplate(), input);
    }

    private String encoded(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
}
