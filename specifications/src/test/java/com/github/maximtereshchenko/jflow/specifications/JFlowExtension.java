package com.github.maximtereshchenko.jflow.specifications;

import com.github.maximtereshchenko.jflow.cloudevents.CloudEventsPlugin;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.testing.TestEnvironmentOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Random;
import org.junit.jupiter.api.extension.*;

final class JFlowExtension implements ParameterResolver, BeforeEachCallback {

    private final ExtensionContext.Namespace namespace = ExtensionContext.Namespace.create(
        JFlowExtension.class
    );

    @Override
    public void beforeEach(ExtensionContext context) throws IOException {
        var workflowDefinitionActivity = new DefaultWorkflowDefinitionActivity(
            Dependencies.INSTANCE.objectMapper
        );
        var cloudEventTaskQueue = "cloud-event-task-queue";
        var cloudEventWorkflowId = "cloud-event-workflow";
        var instant = Instant.parse("2020-01-01T00:00:00Z");
        var secretDirectory = Files.createTempDirectory(null);
        var testWorkflowEnvironment = TestWorkflowEnvironment.newInstance(
            TestEnvironmentOptions.newBuilder()
                .setWorkflowClientOptions(
                    WorkflowClientOptions.newBuilder()
                        .setPlugins(
                            new CloudEventsPlugin(cloudEventTaskQueue, cloudEventWorkflowId),
                            new SpecificationsPlugin(
                                cloudEventWorkflowId,
                                secretDirectory,
                                workflowDefinitionActivity,
                                new Random(0),
                                Clock.fixed(instant, ZoneOffset.UTC)
                            )
                        )
                        .build()
                )
                .setInitialTime(instant)
                .build()
        );
        var workflowClient = testWorkflowEnvironment.getWorkflowClient();
        testWorkflowEnvironment.newWorker(cloudEventTaskQueue);
        var worker = testWorkflowEnvironment.newWorker("task-queue");
        var store = context.getStore(namespace);
        store.put(TestWorkflowEnvironment.class, testWorkflowEnvironment);
        store.put(WorkflowClient.class, workflowClient);
        store.put(Worker.class, worker);
        store.put(
            Workflows.class,
            new Workflows(
                testWorkflowEnvironment,
                worker,
                workflowClient,
                workflowDefinitionActivity,
                secretDirectory
            )
        );
        testWorkflowEnvironment.start();
    }

    @Override
    public Object resolveParameter(
        ParameterContext parameterContext,
        ExtensionContext extensionContext
    ) throws ParameterResolutionException {
        return extensionContext.getStore(namespace).get(parameterContext.getParameter().getType());
    }

    @Override
    public boolean supportsParameter(
        ParameterContext parameterContext,
        ExtensionContext extensionContext
    ) throws ParameterResolutionException {
        var type = parameterContext.getParameter().getType();
        return (
            type == Workflows.class ||
            type == TestWorkflowEnvironment.class ||
            type == WorkflowClient.class ||
            type == Worker.class
        );
    }
}
