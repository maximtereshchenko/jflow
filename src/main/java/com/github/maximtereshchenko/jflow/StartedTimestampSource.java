package com.github.maximtereshchenko.jflow;

import io.temporal.activity.Activity;
import io.temporal.workflow.Workflow;

enum StartedTimestampSource {
    WORKFLOW_RUN {
        @Override
        long epochMilliseconds() {
            return Workflow.getInfo().getRunStartedTimestampMillis();
        }
    },
    ACTIVITY {
        @Override
        long epochMilliseconds() {
            return Activity.getExecutionContext()
                .getInfo()
                .getStartedTimestamp();
        }
    },
    WORKFLOW_CURRENT_TIME {
        @Override
        long epochMilliseconds() {
            return Workflow.currentTimeMillis();
        }
    };

    abstract long epochMilliseconds();
}
