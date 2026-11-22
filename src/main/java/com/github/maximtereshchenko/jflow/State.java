package com.github.maximtereshchenko.jflow;

import java.util.Map;
import java.util.Objects;

public record State(Map<String, Object> context, Map<String, Object> input) {
    public State {
        context = Objects.requireNonNullElse(context, Map.of());
        input = Objects.requireNonNullElse(input, Map.of());
    }

    State(Map<String, Object> input) {
        this(input, input);
    }
}
