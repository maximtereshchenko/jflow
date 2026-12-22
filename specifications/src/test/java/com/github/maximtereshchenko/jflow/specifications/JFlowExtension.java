package com.github.maximtereshchenko.jflow.specifications;

import com.github.maximtereshchenko.jflow.cloudevents.CloudEventsPlugin;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.testing.TestEnvironmentOptions;
import io.temporal.testing.TestWorkflowEnvironment;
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
    public void beforeEach(ExtensionContext context) {
        var inMemoryWorkflowDefinitionsActivity = new InMemoryWorkflowDefinitionsActivity(
            Dependencies.INSTANCE.objectMapper
        );
        var taskQueue = "taskQueue";
        var cloudEventWorkflowId = "cloudEvents";
        var instant = Instant.parse("2020-01-01T00:00:00Z");
        var testWorkflowEnvironment = TestWorkflowEnvironment.newInstance(
            TestEnvironmentOptions.newBuilder()
                .setWorkflowClientOptions(
                    WorkflowClientOptions.newBuilder()
                        .setPlugins(
                            new CloudEventsPlugin(taskQueue, cloudEventWorkflowId),
                            new SpecificationsPlugin(
                                cloudEventWorkflowId,
                                inMemoryWorkflowDefinitionsActivity,
                                new Random(0),
                                Clock.fixed(instant, ZoneOffset.UTC)
                            )
                        )
                        .build()
                )
                .setInitialTime(instant)
                .build()
        );
        testWorkflowEnvironment.newWorker(taskQueue);
        var store = context.getStore(namespace);
        store.put(TestWorkflowEnvironment.class, testWorkflowEnvironment);
        store.put(
            Workflows.class,
            new Workflows(
                testWorkflowEnvironment,
                testWorkflowEnvironment.newWorker("task-queue"),
                testWorkflowEnvironment.getWorkflowClient(),
                inMemoryWorkflowDefinitionsActivity
            )
        );
        testWorkflowEnvironment.start();
    }

    @Override
    public Object resolveParameter(
        ParameterContext parameterContext,
        ExtensionContext extensionContext
    ) throws ParameterResolutionException {
        return extensionContext.getStore(namespace).get(Workflows.class);
    }

    @Override
    public boolean supportsParameter(
        ParameterContext parameterContext,
        ExtensionContext extensionContext
    ) throws ParameterResolutionException {
        return parameterContext.getParameter().getType() == Workflows.class;
    }
}
