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

    final ActivityOptions activityOptions;
    final ApplicationFailures applicationFailures;
    final ArrayAggregationPolicy arrayAggregationPolicy;
    final AsynchronousExecutionPolicy asynchronousExecutionPolicy;
    final Durations durations;
    final FirstExecutionResultAggregationPolicy firstExecutionResultAggregationPolicy;
    final FlowDirectives flowDirectives;
    final LastExecutionResultAggregationPolicy lastExecutionResultAggregationPolicy;
    final NoTimeoutPolicy noTimeoutPolicy;
    final ObjectMapper objectMapper;
    final SmartExpressions smartExpressions;
    final SynchronousExecutionPolicy synchronousExecutionPolicy;
    final TaskTimeoutPolicy taskTimeoutPolicy;
    final Timeouts timeouts;
    final Transformation transformation;
    final Uris uris;
    final Validation validation;
    final WaitActivity waitActivity;

    Dependencies() {
        this.objectMapper = WorkflowFormat.JSON.mapper()
            .copy()
            .enable(SerializationFeature.WRITE_EMPTY_JSON_ARRAYS)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .registerModule(
                new SimpleModule()
                    .addSerializer(new JsonPointerSerializer())
                    .addDeserializer(
                        FlowDirective.class,
                        new FlowDirectiveDeserializer()
                    )
            );
        this.noTimeoutPolicy = new NoTimeoutPolicy();
        this.activityOptions = ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(Integer.MAX_VALUE))
            .setRetryOptions(
                RetryOptions.newBuilder().setMaximumAttempts(1).build()
            )
            .build();
        this.synchronousExecutionPolicy = new SynchronousExecutionPolicy();
        this.asynchronousExecutionPolicy = new AsynchronousExecutionPolicy();
        this.lastExecutionResultAggregationPolicy =
            new LastExecutionResultAggregationPolicy();
        this.firstExecutionResultAggregationPolicy =
            new FirstExecutionResultAggregationPolicy();
        this.flowDirectives = new FlowDirectives();
        this.applicationFailures = new ApplicationFailures();
        this.uris = new Uris(applicationFailures);
        this.arrayAggregationPolicy = new ArrayAggregationPolicy(objectMapper);
        this.smartExpressions = new SmartExpressions(
            new Expressions(applicationFailures, objectMapper),
            applicationFailures
        );
        this.transformation = new Transformation(smartExpressions);
        this.validation = new Validation(applicationFailures, objectMapper);
        this.durations = new Durations(smartExpressions, applicationFailures);
        this.timeouts = new Timeouts(durations, applicationFailures);
        this.taskTimeoutPolicy = new TaskTimeoutPolicy(timeouts);
        this.waitActivity = new WaitActivity(
            taskTimeoutPolicy,
            smartExpressions,
            transformation,
            validation,
            flowDirectives,
            applicationFailures,
            objectMapper,
            durations
        );
    }
}
