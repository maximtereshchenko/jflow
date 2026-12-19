package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.WorkflowFormat;
import io.serverlessworkflow.api.WorkflowReader;
import io.temporal.common.converter.EncodedValues;
import io.temporal.workflow.DynamicWorkflow;
import io.temporal.workflow.Workflow;
import java.io.IOException;
import java.util.UUID;

public final class SpecificationWorkflow implements DynamicWorkflow {

    private final AggregationPolicy aggregationPolicy;
    private final ApplicationFailures applicationFailures;
    private final MultiTaskWorkflow multiTaskWorkflow;
    private final Timeouts timeouts;
    private final Transformation transformation;
    private final Validation validation;

    public SpecificationWorkflow() {
        this.timeouts = Dependencies.INSTANCE.timeouts;
        this.transformation = Dependencies.INSTANCE.transformation;
        this.validation = Dependencies.INSTANCE.validation;
        this.applicationFailures = Dependencies.INSTANCE.applicationFailures;
        this.multiTaskWorkflow = new MultiTaskWorkflow(
            Dependencies.INSTANCE.synchronousExecutionPolicy,
            Dependencies.INSTANCE.durations,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.activityOptions
        );
        this.aggregationPolicy = Dependencies.INSTANCE.lastExecutionResultAggregationPolicy;
    }

    @Override
    public Object execute(EncodedValues args) {
        var workflowDescriptor = workflowDescriptor(args);
        var workflow = workflow(workflowDescriptor);
        var expressionScope = new ExpressionScope().with(workflowDescriptor);
        var reusableComponents = new ReusableComponents(workflow.getUse());
        var timeout = workflow.getTimeout();
        if (timeout == null) {
            return output(workflow, reusableComponents, workflowDescriptor, expressionScope);
        }
        return timeouts.execute(
            reusableComponents,
            workflowDescriptor,
            timeout.getTimeoutDefinition(),
            timeout.getTimeoutReference(),
            expressionScope,
            () -> output(workflow, reusableComponents, workflowDescriptor, expressionScope)
        );
    }

    private JsonNode output(
        io.serverlessworkflow.api.types.Workflow workflow,
        ReusableComponents reusableComponents,
        WorkflowDescriptor workflowDescriptor,
        ExpressionScope expressionScope
    ) {
        validation.validate(workflowDescriptor, workflow.getInput());
        var workflowScope = expressionScope;
        var transformedInput = transformation.transformed(
            workflowDescriptor,
            workflow.getInput(),
            workflowScope
        );
        workflowScope = workflowScope.withContext(transformedInput);
        var executionResult = multiTaskWorkflow.executionResult(
            transformedInput,
            JsonPointer.empty(),
            JsonPointer.empty().appendProperty("do"),
            new SpecificationWorkflowId(workflow.getDocument()),
            reusableComponents,
            workflowDescriptor.definition(),
            workflow.getDo(),
            transformedInput,
            workflowScope,
            aggregationPolicy
        );
        var transformedOutput = transformation.transformed(
            workflowDescriptor,
            workflow.getOutput(),
            executionResult.output(),
            workflowScope.withContext(executionResult.context())
        );
        validation.validate(workflowDescriptor, workflow.getOutput(), transformedOutput);
        return transformedOutput;
    }

    private io.serverlessworkflow.api.types.Workflow workflow(
        WorkflowDescriptor workflowDescriptor
    ) {
        try {
            return WorkflowReader.readWorkflowFromString(
                workflowDescriptor.definition().toString(),
                WorkflowFormat.JSON
            );
        } catch (IOException e) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    ErrorDescriptor.Standard.CONFIGURATION,
                    workflowDescriptor,
                    "Invalid workflow definition",
                    "Could not parse workflow definition:%n%s".formatted(
                        workflowDescriptor.definition()
                    )
                ),
                e
            );
        }
    }

    private WorkflowDescriptor workflowDescriptor(EncodedValues args) {
        var workflowInfo = Workflow.getInfo();
        var chunks = workflowInfo.getWorkflowType().split(":");
        return new WorkflowDescriptor(
            UUID.fromString(workflowInfo.getRunId()),
            Workflow.newLocalActivityStub(WorkflowDefinitionActivity.class).workflowDefinition(
                chunks[0],
                chunks[1],
                chunks[2]
            ),
            args.get(JsonNode.class),
            new DateTimeDescriptor(workflowInfo.getRunStartedTimestampMillis())
        );
    }
}
