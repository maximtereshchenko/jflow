package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.module.SimpleModule;
import io.serverlessworkflow.api.WorkflowFormat;
import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import java.time.Duration;

enum Dependencies {
    INSTANCE;

    final ObjectMapper objectMapper;
    final SmartExpressions smartExpressions;
    final Transformation transformation;
    final Validation validation;
    final Timeouts timeouts;
    final Uris uris;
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
        this.smartExpressions = new SmartExpressions(
            new Expressions(objectMapper)
        );
        this.transformation = new Transformation(smartExpressions);
        this.validation = new Validation(objectMapper);
        var durations = new Durations(smartExpressions);
        this.timeouts = new Timeouts(durations);
        this.uris = new Uris();
        this.activityOptions = ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(Integer.MAX_VALUE))
            .setRetryOptions(
                RetryOptions.newBuilder().setMaximumAttempts(1).build()
            )
            .build();
        this.sequentialWorkflow = new SequentialWorkflow(
            new WaitActivity(
                smartExpressions,
                transformation,
                validation,
                objectMapper,
                durations,
                timeouts
            ),
            durations,
            activityOptions
        );
    }
}
