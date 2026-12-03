package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.WorkflowFormat;
import io.serverlessworkflow.api.WorkflowReader;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.worker.Worker;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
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
            timers(workflowExecution.getWorkflowId())
        );
    }

    private List<Duration> timers(String workflowId) {
        var timers = new ArrayList<Duration>();
        for (var historyEvent : workflowClient
            .fetchHistory(workflowId)
            .getEvents()) {
            if (historyEvent.hasTimerStartedEventAttributes()) {
                var duration = historyEvent
                    .getTimerStartedEventAttributes()
                    .getStartToFireTimeout();
                timers.add(
                    Duration.ofSeconds(
                        duration.getSeconds(),
                        duration.getNanos()
                    )
                );
            }
            if (
                historyEvent.hasChildWorkflowExecutionStartedEventAttributes()
            ) {
                timers.addAll(
                    timers(
                        historyEvent
                            .getChildWorkflowExecutionStartedEventAttributes()
                            .getWorkflowExecution()
                            .getWorkflowId()
                    )
                );
            }
        }
        return timers;
    }
}
