package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.time.Instant;

public record CloudEventDescriptor(
    String specversion,
    String id,
    URI source,
    String type,
    Instant time,
    String subject,
    String datacontenttype,
    URI dataschema,
    JsonNode data
) {}
