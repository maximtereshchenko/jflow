package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.EventFilter;
import java.util.List;

interface CloudEventConsumptionCondition {
    List<EventFilter> eventFilters();

    boolean shouldStop(List<CloudEventDescriptor> consumed, CloudEventDescriptor latest);
}
