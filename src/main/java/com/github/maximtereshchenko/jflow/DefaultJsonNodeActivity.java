package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

final class DefaultJsonNodeActivity implements JsonNodeActivity {

    private final ObjectMapper objectMapper;

    DefaultJsonNodeActivity(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public JsonNode jsonNode(Object object) {
        return objectMapper.valueToTree(object);
    }
}
