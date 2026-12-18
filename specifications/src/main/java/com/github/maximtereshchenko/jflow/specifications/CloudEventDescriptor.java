package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.time.Instant;
import java.util.Map;

public record CloudEventDescriptor(
    String specversion,
    String id,
    URI source,
    String type,
    Instant time,
    String subject,
    String datacontenttype,
    URI dataschema,
    JsonNode data,
    @JsonAnyGetter @JsonAnySetter Map<String, JsonNode> extensionContextAttributes
) {}
