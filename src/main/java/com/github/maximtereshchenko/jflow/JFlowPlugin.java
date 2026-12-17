package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.types.Errors;
import io.temporal.activity.LocalActivityOptions;
import io.temporal.api.enums.v1.WorkflowIdConflictPolicy;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.common.SimplePlugin;
import io.temporal.common.converter.DefaultDataConverter;
import io.temporal.common.converter.JacksonJsonPayloadConverter;
import io.temporal.worker.WorkflowImplementationOptions;
import io.temporal.workflowstreams.WorkflowStreamState;

//todo workflow stream plugin
final class JFlowPlugin extends SimplePlugin {

    JFlowPlugin(
        String cloudEventWorkflowTaskQueue,
        WorkflowDefinitionActivity workflowDefinitionActivity
    ) {
        Errors.setBasePattern("https://open-workflow-specification.org/spec/%s/errors/");
        var dataConverter = DefaultDataConverter.newDefaultInstance().withPayloadConverterOverrides(
            new JacksonJsonPayloadConverter(Dependencies.INSTANCE.objectMapper)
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
                        DefaultTryWorkflow.class,
                        DefaultCloudEventWorkflow.class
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
                        Dependencies.INSTANCE.applicationFailures,
                        Dependencies.INSTANCE.objectMapper,
                        Dependencies.INSTANCE.uris
                    ),
                    new DefaultEmitActivity(
                        Dependencies.INSTANCE.noTimeoutPolicy,
                        Dependencies.INSTANCE.smartExpressions,
                        Dependencies.INSTANCE.transformation,
                        Dependencies.INSTANCE.validation,
                        Dependencies.INSTANCE.flowDirectives,
                        Dependencies.INSTANCE.applicationFailures,
                        Dependencies.INSTANCE.objectMapper,
                        Dependencies.INSTANCE.uris
                    ),
                    new DefaultListenActivity(
                        Dependencies.INSTANCE.noTimeoutPolicy,
                        Dependencies.INSTANCE.smartExpressions,
                        Dependencies.INSTANCE.transformation,
                        Dependencies.INSTANCE.validation,
                        Dependencies.INSTANCE.flowDirectives,
                        Dependencies.INSTANCE.applicationFailures,
                        Dependencies.INSTANCE.objectMapper,
                        Dependencies.INSTANCE.uris,
                        dataConverter
                    )
                )
                .customizeDataConverter(_ -> dataConverter)
                .onWorkerFactoryStart(workerFactory ->
                    WorkflowClient.start(
                        workerFactory
                            .getWorkflowClient()
                            .newWorkflowStub(
                                CloudEventWorkflow.class,
                                WorkflowOptions.newBuilder()
                                    .setWorkflowId(CloudEventWorkflow.NAME)
                                    .setTaskQueue(cloudEventWorkflowTaskQueue)
                                    .setWorkflowIdConflictPolicy(
                                        WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
                                    )
                                    .setWorkflowExecutionTimeout(
                                        Dependencies.INSTANCE.activityOptions.getStartToCloseTimeout()
                                    )
                                    .build()
                            )::start,
                        new WorkflowStreamState()
                    )
                )
        );
    }
}
