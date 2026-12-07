package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.types.Errors;
import io.temporal.activity.LocalActivityOptions;
import io.temporal.common.SimplePlugin;
import io.temporal.common.converter.DefaultDataConverter;
import io.temporal.common.converter.JacksonJsonPayloadConverter;
import io.temporal.worker.WorkflowImplementationOptions;

final class JFlowPlugin extends SimplePlugin {

    JFlowPlugin(WorkflowDefinitionActivity workflowDefinitionActivity) {
        Errors.setBasePattern(
            "https://open-workflow-specification.org/spec/%s/errors/"
        );
        super(
            SimplePlugin.newBuilder("jflow-plugin")
                .initializeWorker((_, worker) ->
                    worker.registerWorkflowImplementationTypes(
                        WorkflowImplementationOptions.newBuilder()
                            .setDefaultLocalActivityOptions(
                                LocalActivityOptions.newBuilder()
                                    .setStartToCloseTimeout(
                                        Dependencies.INSTANCE.activityOptions.getStartToCloseTimeout()
                                    )
                                    .setRetryOptions(
                                        Dependencies.INSTANCE.activityOptions.getRetryOptions()
                                    )
                                    .build()
                            )
                            .build(),
                        SpecificationWorkflow.class,
                        DefaultWaitWorkflow.class,
                        DefaultDoWorkflow.class,
                        DefaultForWorkflow.class,
                        DefaultForkWorkflow.class,
                        DefaultTryWorkflow.class
                    )
                )
                .registerActivitiesImplementations(
                    workflowDefinitionActivity,
                    Dependencies.INSTANCE.smartExpressions,
                    new DefaultSetActivity(
                        Dependencies.INSTANCE.noTimeoutPolicy,
                        Dependencies.INSTANCE.smartExpressions,
                        Dependencies.INSTANCE.transformation,
                        Dependencies.INSTANCE.validation,
                        Dependencies.INSTANCE.flowDirectives,
                        Dependencies.INSTANCE.applicationFailures,
                        Dependencies.INSTANCE.objectMapper
                    ),
                    new DefaultCallHttpActivity(
                        Dependencies.INSTANCE.noTimeoutPolicy,
                        Dependencies.INSTANCE.smartExpressions,
                        Dependencies.INSTANCE.transformation,
                        Dependencies.INSTANCE.validation,
                        Dependencies.INSTANCE.flowDirectives,
                        Dependencies.INSTANCE.applicationFailures,
                        Dependencies.INSTANCE.objectMapper,
                        Dependencies.INSTANCE.uris
                    ),
                    new DefaultSwitchActivity(
                        Dependencies.INSTANCE.noTimeoutPolicy,
                        Dependencies.INSTANCE.smartExpressions,
                        Dependencies.INSTANCE.transformation,
                        Dependencies.INSTANCE.validation,
                        Dependencies.INSTANCE.flowDirectives,
                        Dependencies.INSTANCE.applicationFailures,
                        Dependencies.INSTANCE.objectMapper
                    ),
                    new DefaultRaiseActivity(
                        Dependencies.INSTANCE.noTimeoutPolicy,
                        Dependencies.INSTANCE.smartExpressions,
                        Dependencies.INSTANCE.transformation,
                        Dependencies.INSTANCE.validation,
                        Dependencies.INSTANCE.flowDirectives,
                        Dependencies.INSTANCE.objectMapper,
                        Dependencies.INSTANCE.applicationFailures,
                        Dependencies.INSTANCE.uris
                    )
                )
                .customizeDataConverter(_ ->
                    DefaultDataConverter.newDefaultInstance().withPayloadConverterOverrides(
                        new JacksonJsonPayloadConverter(
                            Dependencies.INSTANCE.objectMapper
                        )
                    )
                )
        );
    }
}
