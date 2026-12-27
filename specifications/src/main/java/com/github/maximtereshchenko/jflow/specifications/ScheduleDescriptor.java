package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;

record ScheduleDescriptor() implements ReferencedDescriptor {
    @Override
    public JsonNode input() {
        return NullNode.getInstance();
    }

    @Override
    public JsonPointer reference() {
        return JsonPointer.empty();
    }
}
