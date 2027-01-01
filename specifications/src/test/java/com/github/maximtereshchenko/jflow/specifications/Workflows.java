package com.github.maximtereshchenko.jflow.specifications;

import io.serverlessworkflow.api.types.Workflow;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.semver4j.Semver;

final class Workflows {

    private final TestWorkflowEnvironment testWorkflowEnvironment;
    private final Worker worker;
    private final WorkflowClient workflowClient;
    private final DefaultWorkflowDefinitionActivity workflowDefinitionActivity;
    private final Path secretDirectory;

    Workflows(
        TestWorkflowEnvironment testWorkflowEnvironment,
        Worker worker,
        WorkflowClient workflowClient,
        DefaultWorkflowDefinitionActivity workflowDefinitionActivity,
        Path secretDirectory
    ) {
        this.testWorkflowEnvironment = testWorkflowEnvironment;
        this.worker = worker;
        this.workflowClient = workflowClient;
        this.workflowDefinitionActivity = workflowDefinitionActivity;
        this.secretDirectory = secretDirectory;
    }

    void addDefinition(String workflowDefinition) throws IOException {
        workflowDefinitionActivity.add(
            Dependencies.INSTANCE.objectMapper.readValue(workflowDefinition, Workflow.class)
        );
    }

    void addSecret(String name, Map<String, Object> value) throws IOException {
        addSecret(name, Dependencies.INSTANCE.objectMapper.writeValueAsString(value));
    }

    void addSecret(String name, String value) throws IOException {
        Files.writeString(secretDirectory.resolve(name), value);
    }

    CompletableFuture<Execution> execution(String namespace, String name, Semver version) {
        return execution(namespace, name, version, Map.of());
    }

    CompletableFuture<Execution> execution(
        String namespace,
        String name,
        Semver version,
        Object input
    ) {
        var workflow = workflowClient.newUntypedWorkflowStub(
            new WorkflowDefinitionId(namespace, name, version).toString(),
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
