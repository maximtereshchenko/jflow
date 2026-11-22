package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

public final class State extends LinkedHashMap<String, Object> {

    State() {
        super();
    }

    State(Map<String, Object> map) {
        super(map);
    }

    State merge(ObjectMapper objectMapper, State state) throws IOException {
        var target = objectMapper.valueToTree(this);
        objectMapper.updateValue(target, state);
        return objectMapper.convertValue(target, State.class);
    }
}
