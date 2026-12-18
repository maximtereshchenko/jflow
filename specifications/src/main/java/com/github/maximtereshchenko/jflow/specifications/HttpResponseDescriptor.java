package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;

record HttpResponseDescriptor(
    HttpRequestDescriptor request,
    int statusCode,
    Map<String, String> headers,
    JsonNode content
) {}
