package com.github.maximtereshchenko.jflow;

import io.temporal.activity.Activity;
import io.temporal.workflow.Workflow;

enum StartedTimestampSource {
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
    },
    WORKFLOW_RUN {
        @Override
        long epochMilliseconds() {
            return Workflow.getInfo().getRunStartedTimestampMillis();
        }
    };

    abstract long epochMilliseconds();
}
