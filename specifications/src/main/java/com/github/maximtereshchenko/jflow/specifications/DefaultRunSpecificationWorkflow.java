package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.RunTask;
import io.serverlessworkflow.api.types.RunWorkflow;
import io.serverlessworkflow.api.types.SubflowConfiguration;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.ChildWorkflowCancellationType;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import org.semver4j.Semver;

public final class DefaultRunSpecificationWorkflow implements RunSpecificationWorkflow {

    private final SmartExpressions smartExpressions;
    private final ApplicationFailures applicationFailures;

    public DefaultRunSpecificationWorkflow() {
        smartExpressions = Dependencies.INSTANCE.smartExpressions;
        applicationFailures = Dependencies.INSTANCE.applicationFailures;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        RunTask taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var runWorkflow = taskDefinition.getRun().getRunWorkflow();
        var subflowConfiguration = runWorkflow.getWorkflow();
        return executionResult(
            startedTaskDescriptor,
            context,
            input,
            runWorkflow,
            Workflow.newUntypedChildWorkflowStub(
                workflowDefinitionId(startedTaskDescriptor, subflowConfiguration).toString(),
                childWorkflowOptions(runWorkflow)
            ).executeAsync(
                JsonNode.class,
                input(startedTaskDescriptor, subflowConfiguration, input, expressionScope)
            )
        );
    }

    private ChildWorkflowOptions childWorkflowOptions(RunWorkflow runWorkflow) {
        var builder = ChildWorkflowOptions.newBuilder();
        if (!runWorkflow.isAwait()) {
            builder
                .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON)
                .setCancellationType(ChildWorkflowCancellationType.ABANDON);
        }
        return builder.build();
    }

    private ExecutionResult executionResult(
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode context,
        JsonNode input,
        RunWorkflow runWorkflow,
        Promise<JsonNode> promise
    ) {
        try {
            return applicationFailures.unwrappingApplicationFailure(() ->
                new ExecutionResult(
                    context,
                    output(runWorkflow, promise, input),
                    FlowCommand.CONTINUE
                )
            );
        } catch (ApplicationFailure e) {
            if (!e.getType().equals(ApplicationFailures.TYPE)) {
                throw e;
            }
            var errorDescriptor = e.getDetails().get(ErrorDescriptor.class);
            throw applicationFailures.applicationFailure(
                errorDescriptor.withInstance(
                    startedTaskDescriptor.reference().append(errorDescriptor.instance())
                ),
                e
            );
        }
    }

    private JsonNode input(
        StartedTaskDescriptor startedTaskDescriptor,
        SubflowConfiguration subflowConfiguration,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var subflowInput = subflowConfiguration.getInput();
        if (subflowInput == null) {
            return input;
        }
        return smartExpressions.evaluated(
            startedTaskDescriptor,
            subflowInput.getAdditionalProperties(),
            input,
            expressionScope
        );
    }

    private JsonNode output(RunWorkflow runWorkflow, Promise<JsonNode> promise, JsonNode input) {
        if (runWorkflow.isAwait()) {
            return promise.get();
        }
        return input;
    }

    private WorkflowDefinitionId workflowDefinitionId(
        StartedTaskDescriptor startedTaskDescriptor,
        SubflowConfiguration subflowConfiguration
    ) {
        var version = subflowConfiguration.getVersion();
        if (version.equalsIgnoreCase("latest")) {
            return Workflow.newLocalActivityStub(WorkflowDefinitionActivity.class)
                .latest(subflowConfiguration.getNamespace(), subflowConfiguration.getName())
                .orElseThrow(() ->
                    applicationFailures.applicationFailure(
                        new ErrorDescriptor(
                            ErrorDescriptor.Standard.CONFIGURATION,
                            startedTaskDescriptor,
                            "Workflow not found",
                            "No workflow definition is registered for '%s:%s:%s'".formatted(
                                subflowConfiguration.getNamespace(),
                                subflowConfiguration.getName(),
                                version
                            )
                        )
                    )
                );
        }
        return new WorkflowDefinitionId(
            subflowConfiguration.getNamespace(),
            subflowConfiguration.getName(),
            new Semver(version)
        );
    }
}
