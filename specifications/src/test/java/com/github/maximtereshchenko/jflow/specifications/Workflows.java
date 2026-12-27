package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.Workflow;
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

    private final TestWorkflowEnvironment testWorkflowEnvironment;
    private final Worker worker;
    private final WorkflowClient workflowClient;
    private final WorkflowDefinitionRegistry workflowDefinitionRegistry;

    Workflows(
        TestWorkflowEnvironment testWorkflowEnvironment,
        Worker worker,
        WorkflowClient workflowClient,
        WorkflowDefinitionRegistry workflowDefinitionRegistry
    ) {
        this.testWorkflowEnvironment = testWorkflowEnvironment;
        this.worker = worker;
        this.workflowClient = workflowClient;
        this.workflowDefinitionRegistry = workflowDefinitionRegistry;
    }

    void add(String workflowDefinition) throws IOException {
        workflowDefinitionRegistry.add(
            Dependencies.INSTANCE.objectMapper.readValue(workflowDefinition, Workflow.class)
        );
    }

    CompletableFuture<Execution> execution(String workflowDefinition) throws IOException {
        return execution(workflowDefinition, Map.of());
    }

    CompletableFuture<Execution> execution(String workflowDefinition, Object input)
        throws IOException {
        var specificationWorkflowDefinition = Dependencies.INSTANCE.objectMapper.readValue(
            workflowDefinition,
            Workflow.class
        );
        workflowDefinitionRegistry.add(specificationWorkflowDefinition);
        var workflow = workflowClient.newUntypedWorkflowStub(
            new WorkflowDefinitionId(specificationWorkflowDefinition.getDocument()).toString(),
            WorkflowOptions.newBuilder().setTaskQueue(worker.getTaskQueue()).build()
        );
        var workflowExecution = workflow.start(input);
        return workflow
            .getResultAsync(Object.class)
            .thenApply(result -> new Execution(result, timers(workflowExecution.getWorkflowId())));
    }

    void wait(Duration duration) {
        testWorkflowEnvironment.sleep(duration);
    }

    private List<Duration> timers(String workflowId) {
        var timers = new ArrayList<Duration>();
        for (var historyEvent : workflowClient.fetchHistory(workflowId).getEvents()) {
            if (historyEvent.hasTimerStartedEventAttributes()) {
                var duration = historyEvent
                    .getTimerStartedEventAttributes()
                    .getStartToFireTimeout();
                timers.add(Duration.ofSeconds(duration.getSeconds(), duration.getNanos()));
            }
            if (historyEvent.hasChildWorkflowExecutionStartedEventAttributes()) {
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
