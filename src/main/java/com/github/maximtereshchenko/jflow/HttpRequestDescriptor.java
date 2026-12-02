package com.github.maximtereshchenko.jflow;

import java.net.URI;
import java.util.Map;

record HttpRequestDescriptor(
    String method,
    URI uri,
    Map<String, String> headers
) {}
