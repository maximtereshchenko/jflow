package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.WorkflowFormat;
import io.serverlessworkflow.api.WorkflowReader;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.history.v1.TimerStartedEventAttributes;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.worker.Worker;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;

final class Workflows {

    private final InMemoryWorkflowDefinitionsActivity inMemorySpecificationActivity;
    private final Worker worker;
    private final WorkflowClient workflowClient;

    Workflows(
        InMemoryWorkflowDefinitionsActivity inMemorySpecificationActivity,
        Worker worker,
        WorkflowClient workflowClient
    ) {
        this.inMemorySpecificationActivity = inMemorySpecificationActivity;
        this.worker = worker;
        this.workflowClient = workflowClient;
    }

    Execution execution(String specification) throws IOException {
        return execution(specification, Map.of());
    }

    Execution execution(String specification, Map<String, Object> input)
        throws IOException {
        var workflowSpecification = WorkflowReader.readWorkflowFromString(
            specification,
            WorkflowFormat.JSON
        );
        inMemorySpecificationActivity.register(
            worker.getTaskQueue(),
            workflowSpecification
        );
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
        var workflowExecution = workflow.start(input);
        return new Execution(
            workflow.getResult(Object.class),
            workflowClient
                .streamHistory(workflowExecution.getWorkflowId())
                .filter(HistoryEvent::hasTimerStartedEventAttributes)
                .map(HistoryEvent::getTimerStartedEventAttributes)
                .map(TimerStartedEventAttributes::getStartToFireTimeout)
                .map(duration ->
                    Duration.ofSeconds(
                        duration.getSeconds(),
                        duration.getNanos()
                    )
                )
                .toList()
        );
    }
}
