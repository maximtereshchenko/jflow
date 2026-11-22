package com.github.maximtereshchenko.jflow;

import java.time.Duration;
import java.util.List;

record Execution(Object output, List<Duration> timers) {}
