package com.github.maximtereshchenko.jflow.specifications;

import java.time.Instant;

record DateTimeDescriptor(Instant iso8601, Epoch epoch) {
    DateTimeDescriptor(long epochMilliseconds) {
        var instant = Instant.ofEpochMilli(epochMilliseconds);
        this(instant, new Epoch(instant.getEpochSecond(), epochMilliseconds));
    }

    record Epoch(long seconds, long milliseconds) {}
}
