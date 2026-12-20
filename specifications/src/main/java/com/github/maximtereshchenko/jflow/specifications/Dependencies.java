package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.module.SimpleModule;
import io.serverlessworkflow.api.WorkflowFormat;
import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import java.time.Duration;

enum Dependencies {
    INSTANCE;

    final ActivityOptions activityOptions;
    final ApplicationFailures applicationFailures;
    final Durations durations;
    final FlowDirectives flowDirectives;
    final ObjectMapper objectMapper;
    final SmartExpressions smartExpressions;
    final Timeouts timeouts;
    final Transformation transformation;
    final Uris uris;
    final Validation validation;
    final SequentialTaskListExecution sequentialTaskListExecution;

    Dependencies() {
        this.objectMapper = WorkflowFormat.JSON.mapper()
            .copy()
            .enable(SerializationFeature.WRITE_EMPTY_JSON_ARRAYS)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .registerModule(
                new SimpleModule()
                    .addSerializer(new JsonPointerSerializer())
                    .addDeserializer(FlowDirective.class, new FlowDirectiveDeserializer())
            );
        this.activityOptions = ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(Integer.MAX_VALUE))
            .setRetryOptions(RetryOptions.newBuilder().setMaximumAttempts(1).build())
            .build();
        this.flowDirectives = new FlowDirectives();
        this.applicationFailures = new ApplicationFailures();
        this.uris = new Uris(applicationFailures);
        this.smartExpressions = new SmartExpressions(
            new JqExpressions(applicationFailures, objectMapper),
            applicationFailures
        );
        this.transformation = new Transformation(smartExpressions);
        this.validation = new Validation(applicationFailures, objectMapper);
        this.durations = new Durations(smartExpressions, applicationFailures);
        this.timeouts = new Timeouts(durations, applicationFailures);
        this.sequentialTaskListExecution = new SequentialTaskListExecution(
            applicationFailures,
            objectMapper
        );
    }
}
