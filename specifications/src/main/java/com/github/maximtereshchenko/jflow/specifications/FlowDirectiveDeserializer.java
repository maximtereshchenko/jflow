package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import java.io.IOException;

final class FlowDirectiveDeserializer extends StdDeserializer<FlowDirective> {

    FlowDirectiveDeserializer() {
        super(FlowDirective.class);
    }

    @Override
    public FlowDirective deserialize(JsonParser jsonParser, DeserializationContext context)
        throws IOException {
        var jsonNode = jsonParser.<JsonNode>readValueAsTree();
        if (jsonNode.isTextual()) {
            return FlowCommand.valueOf(jsonNode.asText());
        }
        return context.readTreeAsValue(jsonNode, TaskNameDirective.class);
    }
}
