package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;

interface ReferencedDescriptor {
    JsonNode input();
    JsonPointer reference();
}
