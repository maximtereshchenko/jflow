package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.ListenTask;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import java.util.List;

@ActivityInterface
public interface ListenActivity {
    @ActivityMethod(name = "Listen")
    List<CloudEventDescriptor> cloudEventDescriptors(
        ListenTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    );
}
