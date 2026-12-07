package com.github.maximtereshchenko.jflow;

import io.temporal.client.WorkflowClientOptions;
import io.temporal.testing.TestEnvironmentOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import org.junit.jupiter.api.extension.*;

final class JFlowExtension implements ParameterResolver, BeforeEachCallback {

    private final ExtensionContext.Namespace namespace =
        ExtensionContext.Namespace.create(JFlowExtension.class);

    @Override
    public void beforeEach(ExtensionContext context) {
        var inMemoryWorkflowDefinitionsActivity =
            new InMemoryWorkflowDefinitionsActivity(
                Dependencies.INSTANCE.objectMapper
            );
        var testWorkflowEnvironment = TestWorkflowEnvironment.newInstance(
            TestEnvironmentOptions.newBuilder()
                .setWorkflowClientOptions(
                    WorkflowClientOptions.newBuilder()
                        .setPlugins(
                            new JFlowPlugin(inMemoryWorkflowDefinitionsActivity)
                        )
                        .build()
                )
                .build()
        );
        context
            .getStore(namespace)
            .put(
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
