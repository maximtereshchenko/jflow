package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.types.TaskBase;
import io.temporal.workflow.Workflow;

abstract class WorkflowAdapterActivity<T extends TaskBase> extends BaseActivity<T> {

    WorkflowAdapterActivity() {
        super(
            Dependencies.INSTANCE.smartExpressions,
            Dependencies.INSTANCE.objectMapper
        );
    }

    @Override
    long startedTimestampEpochMilliseconds() {
        return Workflow.getInfo().getRunStartedTimestampMillis();
    }
}
