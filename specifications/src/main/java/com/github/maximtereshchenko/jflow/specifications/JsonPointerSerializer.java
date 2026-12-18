package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import java.io.IOException;

final class JsonPointerSerializer extends StdSerializer<JsonPointer> {

    JsonPointerSerializer() {
        super(JsonPointer.class);
    }

    @Override
    public void serialize(
        JsonPointer jsonPointer,
        JsonGenerator jsonGenerator,
        SerializerProvider serializerProvider
    ) throws IOException {
        jsonGenerator.writeString(jsonPointer.toString());
    }
}
