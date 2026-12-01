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

    @Override
    public Object execute(EncodedValues args) {
        var workflowDescriptor = workflowDescriptor(args);
        try {
            return Dependencies.INSTANCE.sequentialWorkflow
                .executionResult(
                    workflowDescriptor.input(),
                    JsonPointer.empty(),
                    JsonPointer.empty().appendProperty("do"),
                    workflowDescriptor.definition(),
                    WorkflowReader.readWorkflowFromString(
                        workflowDescriptor.definition().toString(),
                        WorkflowFormat.JSON
                    ).getDo(),
                    workflowDescriptor.input(),
                    new ExpressionScope()
                        .with(workflowDescriptor)
                        .withContext(workflowDescriptor.input())
                )
                .output();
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
