package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.time.Instant;

// todo specversion
public record CloudEventDescriptor(
    String id,
    URI source,
    String type,
    Instant time,
    String subject,
    String datacontenttype,
    URI dataschema,
    JsonNode data
) {}
