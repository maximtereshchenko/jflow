package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.TaskBase;
import io.temporal.workflow.Workflow;

abstract class WorkflowAdapterActivity<T extends TaskBase> extends BaseActivity<T> {

    WorkflowAdapterActivity(
        SmartExpressions smartExpressions,
        ObjectMapper objectMapper
    ) {
        super(smartExpressions, objectMapper);
    }

    @Override
    long startedTimestampEpochMilliseconds() {
        return Workflow.getInfo().getRunStartedTimestampMillis();
    }
}
