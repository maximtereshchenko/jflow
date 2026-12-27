package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.common.converter.EncodedValues;
import io.temporal.workflow.DynamicWorkflow;
import io.temporal.workflow.Workflow;
import java.io.IOException;
import java.util.UUID;

public final class SpecificationWorkflow implements DynamicWorkflow {

    private final SequentialTaskListExecution sequentialTaskListExecution;
    private final ObjectMapper objectMapper;
    private final ApplicationFailures applicationFailures;
    private final Timeouts timeouts;
    private final Transformation transformation;
    private final Validation validation;

    public SpecificationWorkflow() {
        this.sequentialTaskListExecution = Dependencies.INSTANCE.sequentialTaskListExecution;
        this.objectMapper = Dependencies.INSTANCE.objectMapper;
        this.applicationFailures = Dependencies.INSTANCE.applicationFailures;
        this.timeouts = Dependencies.INSTANCE.timeouts;
        this.transformation = Dependencies.INSTANCE.transformation;
        this.validation = Dependencies.INSTANCE.validation;
    }

    @Override
    public Object execute(EncodedValues args) {
        var workflowDescriptor = workflowDescriptor(args);
        var workflow = workflow(workflowDescriptor);
        var expressionScope = new ExpressionScope().with(workflowDescriptor);
        var reusableComponents = ReusableComponents.from(workflow.getUse());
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
        var executionResult = sequentialTaskListExecution.executionResult(
            transformedInput,
            JsonPointer.empty().appendProperty("do"),
            new WorkflowDefinitionId(workflow.getDocument()),
            reusableComponents,
            workflow.getDo(),
            transformedInput,
            workflowScope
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
            return objectMapper.readValue(
                workflowDescriptor.definition().toString(),
                io.serverlessworkflow.api.types.Workflow.class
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
        return new WorkflowDescriptor(
            UUID.fromString(workflowInfo.getRunId()),
            Workflow.newLocalActivityStub(WorkflowDefinitionActivity.class).workflowDefinition(
                new WorkflowDefinitionId(workflowInfo.getWorkflowType())
            ),
            args.get(JsonNode.class),
            new DateTimeDescriptor(workflowInfo.getRunStartedTimestampMillis())
        );
    }
}
