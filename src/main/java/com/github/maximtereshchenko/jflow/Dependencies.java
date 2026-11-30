package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.serverlessworkflow.api.WorkflowFormat;
import io.temporal.activity.ActivityOptions;
import io.temporal.activity.LocalActivityOptions;
import io.temporal.workflow.ChildWorkflowOptions;
import java.time.Duration;

enum Dependencies {
    INSTANCE;

    final ObjectMapper objectMapper;
    final SmartExpressions smartExpressions;
    final ExpressionsActivity expressionsActivity;
    final SetActivity setActivity;
    final SequentialWorkflow sequentialWorkflow;
    final ActivityOptions activityOptions;
    final LocalActivityOptions localActivityOptions;
    final ChildWorkflowOptions childWorkflowOptions;

    Dependencies() {
        this.objectMapper = WorkflowFormat.JSON.mapper()
            .copy()
            .enable(SerializationFeature.WRITE_EMPTY_JSON_ARRAYS)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        this.expressionsActivity = new Expressions(objectMapper);
        this.smartExpressions = new SmartExpressions(expressionsActivity);
        this.setActivity = new DefaultSetActivity(
            smartExpressions,
            objectMapper
        );
        this.sequentialWorkflow = new SequentialWorkflow(
            new WaitActivity(smartExpressions, objectMapper)
        );
        this.activityOptions = ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(Integer.MAX_VALUE))
            .build();
        this.localActivityOptions = LocalActivityOptions.newBuilder()
            .setStartToCloseTimeout(activityOptions.getStartToCloseTimeout())
            .build();
        this.childWorkflowOptions = ChildWorkflowOptions.newBuilder().build();
    }
}
