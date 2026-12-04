package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.TaskBase;
import java.util.function.Supplier;

final class TaskTimeoutPolicy implements TimeoutPolicy {

    private final Timeouts timeouts;

    TaskTimeoutPolicy(Timeouts timeouts) {
        this.timeouts = timeouts;
    }

    @Override
    public <T extends TaskBase, R> R execute(
        JsonPointer jsonPointer,
        T taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope,
        Supplier<R> supplier
    ) {
        var timeout = taskDefinition.getTimeout();
        if (timeout == null) {
            return supplier.get();
        }
        return timeouts.execute(
            jsonPointer.appendProperty("timeout"),
            timeout.getTaskTimeoutDefinition(),
            input,
            expressionScope,
            supplier
        );
    }
}
