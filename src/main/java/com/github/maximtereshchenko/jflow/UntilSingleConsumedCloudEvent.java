package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.EventFilter;
import java.util.List;

final class UntilSingleConsumedCloudEvent implements CloudEventConsumptionCondition {

    @Override
    public List<EventFilter> eventFilters() {
        return List.of();
    }

    @Override
    public boolean shouldStop(List<CloudEventDescriptor> consumed, CloudEventDescriptor latest) {
        return !consumed.isEmpty();
    }
}
