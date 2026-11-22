package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.WorkflowFormat;
import io.serverlessworkflow.api.WorkflowReader;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.worker.Worker;
import java.io.IOException;

final class Workflows {

    private final InMemorySpecificationActivity inMemorySpecificationActivity;
    private final Worker worker;
    private final WorkflowClient workflowClient;

    Workflows(
        InMemorySpecificationActivity inMemorySpecificationActivity,
        Worker worker,
        WorkflowClient workflowClient
    ) {
        this.inMemorySpecificationActivity = inMemorySpecificationActivity;
        this.worker = worker;
        this.workflowClient = workflowClient;
    }

    State start(String specification) throws IOException {
        var workflowSpecification = WorkflowReader.readWorkflowFromString(
            specification,
            WorkflowFormat.JSON
        );
        inMemorySpecificationActivity.register(workflowSpecification);
        var document = workflowSpecification.getDocument();
        var workflow = workflowClient.newUntypedWorkflowStub(
            "%s:%s:%s".formatted(
                document.getNamespace(),
                document.getName(),
                document.getVersion()
            ),
            WorkflowOptions.newBuilder()
                .setTaskQueue(worker.getTaskQueue())
                .build()
        );
        workflow.start();
        return workflow.getResult(State.class);
    }
}
