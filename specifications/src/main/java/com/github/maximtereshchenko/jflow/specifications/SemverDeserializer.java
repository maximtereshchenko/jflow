package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import java.io.IOException;
import org.semver4j.Semver;

final class SemverDeserializer extends StdDeserializer<Semver> {

    SemverDeserializer() {
        super(Semver.class);
    }

    @Override
    public Semver deserialize(JsonParser jsonParser, DeserializationContext context)
        throws IOException {
        return new Semver(jsonParser.getText());
    }
}
