package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.TaskBase;
import io.temporal.activity.Activity;

abstract class StandaloneActivity<T extends TaskBase> extends BaseActivity<T> {

    StandaloneActivity(
        SmartExpressions smartExpressions,
        ObjectMapper objectMapper
    ) {
        super(smartExpressions, objectMapper);
    }

    @Override
    final long startedTimestampEpochMilliseconds() {
        return Activity.getExecutionContext().getInfo().getStartedTimestamp();
    }
}
