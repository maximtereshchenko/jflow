package com.github.maximtereshchenko.jflow;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.WorkflowFormat;
import io.serverlessworkflow.api.WorkflowReader;
import io.temporal.common.converter.EncodedValues;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.DynamicWorkflow;
import io.temporal.workflow.Workflow;
import java.io.IOException;
import java.util.UUID;

public final class SpecificationWorkflow implements DynamicWorkflow {

    private final Transformation transformation;
    private final Validation validation;
    private final SequentialWorkflow sequentialWorkflow;

    public SpecificationWorkflow() {
        this.transformation = Dependencies.INSTANCE.transformation;
        this.validation = Dependencies.INSTANCE.validation;
        this.sequentialWorkflow = Dependencies.INSTANCE.sequentialWorkflow;
    }

    @Override
    public Object execute(EncodedValues args) {
        var workflowDescriptor = workflowDescriptor(args);
        var workflow = workflow(workflowDescriptor);
        validation.validate(workflow.getInput(), workflowDescriptor.input());
        var expressionScope = new ExpressionScope().with(workflowDescriptor);
        var transformedInput = transformation.transformed(
            workflow.getInput(),
            workflowDescriptor.input(),
            expressionScope
        );
        expressionScope = expressionScope.withContext(transformedInput);
        var executionResult = sequentialWorkflow.executionResult(
            transformedInput,
            JsonPointer.empty(),
            JsonPointer.empty().appendProperty("do"),
            workflowDescriptor.definition(),
            workflow.getDo(),
            transformedInput,
            expressionScope
        );
        var transformedOutput = transformation.transformed(
            workflow.getOutput(),
            executionResult.output(),
            expressionScope.withContext(executionResult.context())
        );
        validation.validate(workflow.getOutput(), transformedOutput);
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
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                "Could not parse workflow definition:%n%s".formatted(
                    workflowDescriptor.definition()
                ),
                ErrorCode.CONFIGURATION,
                e
            );
        }
    }

    private WorkflowDescriptor workflowDescriptor(EncodedValues args) {
        var workflowInfo = Workflow.getInfo();
        var chunks = workflowInfo.getWorkflowType().split(":");
        return new WorkflowDescriptor(
            UUID.fromString(workflowInfo.getRunId()),
            Workflow.newLocalActivityStub(
                WorkflowDefinitionActivity.class
            ).workflowDefinition(chunks[0], chunks[1], chunks[2]),
            args.get(JsonNode.class),
            new DateTimeDescriptor(workflowInfo.getRunStartedTimestampMillis())
        );
    }
}
