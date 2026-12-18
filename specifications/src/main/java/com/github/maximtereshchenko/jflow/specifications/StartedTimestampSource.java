package com.github.maximtereshchenko.jflow.specifications;

import io.temporal.activity.Activity;
import io.temporal.workflow.Workflow;

enum StartedTimestampSource {
    ACTIVITY {
        @Override
        long epochMilliseconds() {
            return Activity.getExecutionContext().getInfo().getStartedTimestamp();
        }
    },
    WORKFLOW {
        @Override
        long epochMilliseconds() {
            return Workflow.getInfo().getRunStartedTimestampMillis();
        }
    };

    abstract long epochMilliseconds();
}
