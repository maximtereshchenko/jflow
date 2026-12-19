package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.TaskBase;
import java.util.function.Supplier;

final class TaskTimeoutPolicy implements TimeoutPolicy {

    private final Timeouts timeouts;

    TaskTimeoutPolicy(Timeouts timeouts) {
        this.timeouts = timeouts;
    }

    @Override
    public <T extends TaskBase, R> R execute(
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        T taskDefinition,
        ExpressionScope expressionScope,
        Supplier<R> supplier
    ) {
        var taskTimeout = taskDefinition.getTimeout();
        if (taskTimeout == null) {
            return supplier.get();
        }
        return timeouts.execute(
            reusableComponents,
            startedTaskDescriptor,
            taskTimeout.getTaskTimeoutDefinition(),
            taskTimeout.getTaskTimeoutReference(),
            expressionScope,
            supplier
        );
    }
}
