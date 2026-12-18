package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.TaskBase;
import java.util.function.Supplier;

interface TimeoutPolicy {
    <T extends TaskBase, R> R execute(
        StartedTaskDescriptor startedTaskDescriptor,
        T taskDefinition,
        ExpressionScope expressionScope,
        Supplier<R> supplier
    );
}
