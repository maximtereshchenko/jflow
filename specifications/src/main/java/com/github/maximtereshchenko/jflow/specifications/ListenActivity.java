package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.ListenTo;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import java.util.List;

@ActivityInterface
public interface ListenActivity {
    @ActivityMethod(name = "Listen")
    List<CloudEventDescriptor> cloudEventDescriptors(
        ReferencedDescriptor referencedDescriptor,
        ListenTo listenTo,
        JsonNode input,
        ExpressionScope expressionScope
    );
}
