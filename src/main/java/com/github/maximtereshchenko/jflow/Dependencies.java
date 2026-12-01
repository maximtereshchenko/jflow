package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.module.SimpleModule;
import io.serverlessworkflow.api.WorkflowFormat;
import io.temporal.activity.ActivityOptions;
import java.time.Duration;

enum Dependencies {
    INSTANCE;

    final ObjectMapper objectMapper;
    final SmartExpressions smartExpressions;
    final Durations durations;
    final ExpressionsActivity expressionsActivity;
    final SetActivity setActivity;
    final SequentialWorkflow sequentialWorkflow;
    final ActivityOptions activityOptions;

    Dependencies() {
        this.objectMapper = WorkflowFormat.JSON.mapper()
            .copy()
            .enable(SerializationFeature.WRITE_EMPTY_JSON_ARRAYS)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .registerModule(
                new SimpleModule().addSerializer(new JsonPointerSerializer())
            );
        this.expressionsActivity = new Expressions(objectMapper);
        this.smartExpressions = new SmartExpressions(expressionsActivity);
        this.durations = new Durations(smartExpressions);
        this.setActivity = new DefaultSetActivity(
            smartExpressions,
            objectMapper
        );
        this.sequentialWorkflow = new SequentialWorkflow(
            new WaitActivity(smartExpressions, objectMapper, durations)
        );
        this.activityOptions = ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(Integer.MAX_VALUE))
            .build();
    }
}
