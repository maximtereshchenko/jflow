package com.github.maximtereshchenko.jflow.specifications;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class DefaultSecretFileActivity implements SecretFileActivity {

    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultSecretFileActivity.class);

    private final Path directory;

    DefaultSecretFileActivity(Path directory) {
        this.directory = directory;
    }

    @Override
    public Optional<String> content(String name) {
        var path = directory.resolve(name);
        try {
            return Optional.of(Files.readString(path));
        } catch (IOException e) {
            LOGGER.debug("Could not read file '{}'", path, e);
            return Optional.empty();
        }
    }
}
