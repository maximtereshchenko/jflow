package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = CompletedTaskDescriptor.class),
    @JsonSubTypes.Type(value = NotStartedTaskDescriptor.class),
    @JsonSubTypes.Type(value = ScheduleDescriptor.class),
    @JsonSubTypes.Type(value = StartedTaskDescriptor.class),
    @JsonSubTypes.Type(value = WorkflowDescriptor.class),
})
public sealed interface ReferencedDescriptor
    permits
        CompletedTaskDescriptor,
        NotStartedTaskDescriptor,
        ScheduleDescriptor,
        StartedTaskDescriptor,
        WorkflowDescriptor
{
    JsonNode input();

    JsonPointer reference();
}
