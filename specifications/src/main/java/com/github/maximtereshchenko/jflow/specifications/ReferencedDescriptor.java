package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;

public interface ReferencedDescriptor {
    JsonNode input();

    JsonPointer reference();
}
