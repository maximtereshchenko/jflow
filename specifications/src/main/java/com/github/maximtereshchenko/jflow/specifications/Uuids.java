package com.github.maximtereshchenko.jflow.specifications;

import java.util.Random;
import java.util.UUID;

final class Uuids {

    private final Random random;

    Uuids(Random random) {
        this.random = random;
    }

    UUID uuidV4() {
        return new UUID(
            (random.nextLong() & ~0x000000000000f000L) | 0x0000000000004000L,
            (random.nextLong() & ~0xc000000000000000L) | 0x8000000000000000L
        );
    }
}
