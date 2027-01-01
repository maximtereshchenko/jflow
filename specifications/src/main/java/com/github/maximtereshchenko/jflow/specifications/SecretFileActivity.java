package com.github.maximtereshchenko.jflow.specifications;

import io.temporal.activity.ActivityInterface;
import java.util.Optional;

@ActivityInterface
public interface SecretFileActivity {
    Optional<String> content(String name);
}
