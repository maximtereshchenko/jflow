package com.github.maximtereshchenko.jflow.cloudevents;

import io.temporal.api.enums.v1.WorkflowIdConflictPolicy;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.common.SimplePlugin;
import io.temporal.workflowstreams.WorkflowStreamState;
import java.time.Duration;

public final class CloudEventsPlugin extends SimplePlugin {

    public CloudEventsPlugin(String taskQueue, String workflowId) {
        super(
            SimplePlugin.newBuilder("jflow-cloud-events-plugin")
                .registerWorkflowImplementationTypes(DefaultCloudEventWorkflow.class)
                .onWorkerFactoryStart(workerFactory ->
                    WorkflowClient.start(
                        workerFactory
                            .getWorkflowClient()
                            .newWorkflowStub(
                                CloudEventWorkflow.class,
                                WorkflowOptions.newBuilder()
                                    .setWorkflowId(workflowId)
                                    .setTaskQueue(taskQueue)
                                    .setWorkflowIdConflictPolicy(
                                        WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
                                    )
                                    .setWorkflowExecutionTimeout(
                                        Duration.ofSeconds(Integer.MAX_VALUE)
                                    )
                                    .build()
                            )::start,
                        new WorkflowStreamState()
                    )
                )
        );
    }
}
