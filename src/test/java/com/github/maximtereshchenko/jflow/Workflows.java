package com.github.maximtereshchenko.jflow;

import io.serverlessworkflow.api.WorkflowFormat;
import io.serverlessworkflow.api.WorkflowReader;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

final class Workflows {

    private final InMemoryWorkflowDefinitionsActivity inMemorySpecificationActivity;
    private final TestWorkflowEnvironment testWorkflowEnvironment;
    private final Worker worker;
    private final WorkflowClient workflowClient;

    Workflows(
        TestWorkflowEnvironment testWorkflowEnvironment,
        Worker worker,
        WorkflowClient workflowClient,
        InMemoryWorkflowDefinitionsActivity inMemorySpecificationActivity
    ) {
        this.testWorkflowEnvironment = testWorkflowEnvironment;
        this.worker = worker;
        this.workflowClient = workflowClient;
        this.inMemorySpecificationActivity = inMemorySpecificationActivity;
    }

    CompletableFuture<Execution> execution(String specification)
        throws IOException {
        return execution(specification, Map.of());
    }

    CompletableFuture<Execution> execution(
        String specification,
        Map<String, Object> input
    ) throws IOException {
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
        var workflowExecution = workflow.start(input);
        return workflow
            .getResultAsync(Object.class)
            .thenApply(result ->
                new Execution(result, timers(workflowExecution.getWorkflowId()))
            );
    }

    void wait(Duration duration) {
        testWorkflowEnvironment.sleep(duration);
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
