package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.EventFilter;
import java.util.List;

final class UntilCloudEventsConsumed implements CloudEventConsumptionCondition {

    private final CloudEventConsumption eventConsumption;
    private final List<EventFilter> eventFilters;

    UntilCloudEventsConsumed(
        CloudEventConsumption eventConsumption,
        List<EventFilter> eventFilters
    ) {
        this.eventConsumption = eventConsumption;
        this.eventFilters = eventFilters;
    }

    @Override
    public List<EventFilter> eventFilters() {
        return eventFilters;
    }

    @Override
    public boolean shouldStop(List<CloudEventDescriptor> consumed, CloudEventDescriptor latest) {
        return eventConsumption.onNext(latest).isPresent();
    }
}
