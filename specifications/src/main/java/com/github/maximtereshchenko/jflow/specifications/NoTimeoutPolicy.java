package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.TaskBase;
import java.util.function.Supplier;

final class NoTimeoutPolicy implements TimeoutPolicy {

    @Override
    public <T extends TaskBase, R> R execute(
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        T taskDefinition,
        ExpressionScope expressionScope,
        Supplier<R> supplier
    ) {
        return supplier.get();
    }
}
