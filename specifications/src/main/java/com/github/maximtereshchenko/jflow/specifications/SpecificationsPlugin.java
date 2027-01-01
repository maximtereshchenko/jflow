package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.types.Errors;
import io.temporal.activity.ActivityOptions;
import io.temporal.activity.LocalActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.common.SimplePlugin;
import io.temporal.common.converter.DefaultDataConverter;
import io.temporal.common.converter.JacksonJsonPayloadConverter;
import io.temporal.worker.WorkflowImplementationOptions;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Random;

final class SpecificationsPlugin extends SimplePlugin {

    SpecificationsPlugin(
        String cloudEventWorkflowId,
        Path secretDirectory,
        WorkflowDefinitionActivity workflowDefinitionActivity,
        Random random,
        Clock clock
    ) {
        Errors.setBasePattern("https://open-workflow-specification.org/spec/%s/errors/");
        var startToCloseTimeout = Duration.ofSeconds(Integer.MAX_VALUE);
        var retryOptions = RetryOptions.newBuilder().setMaximumAttempts(1).build();
        var dataConverter = DefaultDataConverter.newDefaultInstance().withPayloadConverterOverrides(
            new JacksonJsonPayloadConverter(Dependencies.INSTANCE.objectMapper)
        );
        var uris = new Uris(Dependencies.INSTANCE.applicationFailures);
        var uuids = new Uuids(random);
        super(
            SimplePlugin.newBuilder("jflow-specifications-plugin")
                .initializeWorker((_, worker) ->
                    worker.registerWorkflowImplementationTypes(
                        WorkflowImplementationOptions.newBuilder()
                            .setDefaultLocalActivityOptions(
                                LocalActivityOptions.newBuilder()
                                    .setStartToCloseTimeout(startToCloseTimeout)
                                    .setRetryOptions(retryOptions)
                                    .build()
                            )
                            .setDefaultActivityOptions(
                                ActivityOptions.newBuilder()
                                    .setStartToCloseTimeout(startToCloseTimeout)
                                    .setRetryOptions(retryOptions)
                                    .build()
                            )
                            .build(),
                        SpecificationWorkflow.class,
                        DefaultScheduleAfterWorkflow.class,
                        DefaultScheduleOnWorkflow.class,
                        DefaultTaskBaseWorkflow.class,
                        DefaultWaitWorkflow.class,
                        DefaultDoWorkflow.class,
                        DefaultForWorkflow.class,
                        DefaultForkWorkflow.class,
                        DefaultTryWorkflow.class,
                        DefaultListenWorkflow.class,
                        DefaultCallFunctionWorkflow.class,
                        DefaultRunSpecificationWorkflow.class
                    )
                )
                .registerActivitiesImplementations(
                    workflowDefinitionActivity,
                    new DefaultSecretFileActivity(secretDirectory),
                    new DefaultSetActivity(Dependencies.INSTANCE.smartExpressions),
                    new DefaultCallHttpActivity(
                        Dependencies.INSTANCE.smartExpressions,
                        Dependencies.INSTANCE.applicationFailures,
                        Dependencies.INSTANCE.objectMapper,
                        uris,
                        new Authentication(
                            Dependencies.INSTANCE.applicationFailures,
                            uris,
                            uuids,
                            Dependencies.INSTANCE.objectMapper,
                            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build(),
                            random,
                            clock
                        )
                    ),
                    new DefaultSwitchActivity(
                        Dependencies.INSTANCE.smartExpressions,
                        Dependencies.INSTANCE.flowDirectives
                    ),
                    new DefaultRaiseActivity(
                        Dependencies.INSTANCE.smartExpressions,
                        Dependencies.INSTANCE.applicationFailures,
                        uris
                    ),
                    new DefaultEmitActivity(
                        Dependencies.INSTANCE.smartExpressions,
                        uris,
                        uuids,
                        clock,
                        cloudEventWorkflowId
                    ),
                    new DefaultListenActivity(
                        Dependencies.INSTANCE.smartExpressions,
                        Dependencies.INSTANCE.applicationFailures,
                        uris,
                        dataConverter,
                        cloudEventWorkflowId
                    )
                )
                .customizeDataConverter(_ -> dataConverter)
        );
    }
}
