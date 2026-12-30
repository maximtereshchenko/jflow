package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import java.io.IOException;
import org.semver4j.Semver;

final class SemverSerializer extends StdSerializer<Semver> {

    SemverSerializer() {
        super(Semver.class);
    }

    @Override
    public void serialize(Semver value, JsonGenerator jsonGenerator, SerializerProvider provider)
        throws IOException {
        jsonGenerator.writeString(value.toString());
    }
}
