package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.module.SimpleModule;
import io.serverlessworkflow.api.WorkflowFormat;
import org.semver4j.Semver;

//todo activities
enum Dependencies {
    INSTANCE;

    final ApplicationFailures applicationFailures;
    final Durations durations;
    final FlowDirectives flowDirectives;
    final ObjectMapper objectMapper;
    final SmartExpressions smartExpressions;
    final Timeouts timeouts;
    final Transformation transformation;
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
                    .addSerializer(new SemverSerializer())
                    .addDeserializer(FlowDirective.class, new FlowDirectiveDeserializer())
                    .addDeserializer(Semver.class, new SemverDeserializer())
            );
        this.flowDirectives = new FlowDirectives();
        this.applicationFailures = new ApplicationFailures();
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
