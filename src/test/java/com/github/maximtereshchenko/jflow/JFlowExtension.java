package com.github.maximtereshchenko.jflow;

import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.testing.TestWorkflowExtension;
import io.temporal.worker.Worker;
import java.lang.reflect.Parameter;
import java.util.Optional;
import org.junit.jupiter.api.extension.*;
import org.junit.platform.commons.util.ReflectionUtils;

final class JFlowExtension
    implements
        ParameterResolver,
        TestWatcher,
        BeforeEachCallback,
        AfterEachCallback
{

    private final InMemorySpecificationActivity inMemorySpecificationActivity =
        new InMemorySpecificationActivity();
    private final TestWorkflowExtension testWorkflowExtension =
        TestWorkflowExtension.newBuilder()
            .registerWorkflowImplementationTypes()
            .setActivityImplementations()
            .setWorkflowClientOptions(
                WorkflowClientOptions.newBuilder()
                    .setPlugins(new JFlowPlugin(inMemorySpecificationActivity))
                    .build()
            )
            .build();

    @Override
    public void testFailed(ExtensionContext context, Throwable cause) {
        testWorkflowExtension.testFailed(context, cause);
    }

    @Override
    public void afterEach(ExtensionContext context) {
        testWorkflowExtension.afterEach(context);
    }

    @Override
    public void beforeEach(ExtensionContext context) {
        inMemorySpecificationActivity.clear();
        testWorkflowExtension.beforeEach(context);
    }

    @Override
    public boolean supportsParameter(
        ParameterContext parameterContext,
        ExtensionContext extensionContext
    ) throws ParameterResolutionException {
        return parameterContext.getParameter().getType() == Workflows.class;
    }

    @Override
    public Object resolveParameter(
        ParameterContext parameterContext,
        ExtensionContext extensionContext
    ) throws ParameterResolutionException {
        return new Workflows(
            inMemorySpecificationActivity,
            (Worker) testWorkflowExtension.resolveParameter(
                new FakeParameterContext(0),
                extensionContext
            ),
            (WorkflowClient) testWorkflowExtension.resolveParameter(
                new FakeParameterContext(1),
                extensionContext
            )
        );
    }

    private static final class FakeParameterContext
        implements ParameterContext
    {

        private final int index;

        FakeParameterContext(int index) {
            this.index = index;
        }

        @Override
        public Parameter getParameter() {
            return ReflectionUtils.findMethod(
                getClass(),
                "parameters",
                Worker.class,
                WorkflowClient.class
            )
                .map(method -> method.getParameters()[index])
                .orElseThrow();
        }

        @Override
        public int getIndex() {
            return index;
        }

        @Override
        public Optional<Object> getTarget() {
            return Optional.empty();
        }

        private void parameters(Worker worker, WorkflowClient workflowClient) {}
    }
}
