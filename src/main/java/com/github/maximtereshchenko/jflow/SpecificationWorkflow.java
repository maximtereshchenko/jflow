package com.github.maximtereshchenko.jflow;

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

    private final Timeouts timeouts;
    private final Transformation transformation;
    private final Validation validation;
    private final ApplicationFailures applicationFailures;
    private final MultiTaskWorkflow multiTaskWorkflow;
    private final AggregationPolicy aggregationPolicy;

    public SpecificationWorkflow() {
        this.timeouts = Dependencies.INSTANCE.timeouts;
        this.transformation = Dependencies.INSTANCE.transformation;
        this.validation = Dependencies.INSTANCE.validation;
        this.applicationFailures = Dependencies.INSTANCE.applicationFailures;
        this.multiTaskWorkflow = new MultiTaskWorkflow(
            Dependencies.INSTANCE.synchronousExecutionPolicy,
            Dependencies.INSTANCE.waitActivity,
            Dependencies.INSTANCE.durations,
            Dependencies.INSTANCE.applicationFailures,
            Dependencies.INSTANCE.activityOptions
        );
        this.aggregationPolicy =
            Dependencies.INSTANCE.lastExecutionResultAggregationPolicy;
    }

    @Override
    public Object execute(EncodedValues args) {
        var workflowDescriptor = workflowDescriptor(args);
        var jsonPointer = JsonPointer.empty();
        var workflow = workflow(jsonPointer, workflowDescriptor);
        var expressionScope = new ExpressionScope().with(workflowDescriptor);
        var timeout = workflow.getTimeout();
        if (timeout == null) {
            return output(
                jsonPointer,
                workflow,
                workflowDescriptor,
                expressionScope
            );
        }
        return timeouts.execute(
            jsonPointer.appendProperty("timeout"),
            timeout.getTimeoutDefinition(),
            workflowDescriptor.input(),
            expressionScope,
            () ->
                output(
                    jsonPointer,
                    workflow,
                    workflowDescriptor,
                    expressionScope
                )
        );
    }

    private JsonNode output(
        JsonPointer jsonPointer,
        io.serverlessworkflow.api.types.Workflow workflow,
        WorkflowDescriptor workflowDescriptor,
        ExpressionScope expressionScope
    ) {
        var inputPointer = jsonPointer.appendProperty("input");
        validation.validate(
            inputPointer,
            workflow.getInput(),
            workflowDescriptor.input()
        );
        var workflowScope = expressionScope;
        var transformedInput = transformation.transformed(
            inputPointer,
            workflow.getInput(),
            workflowDescriptor.input(),
            workflowScope
        );
        workflowScope = workflowScope.withContext(transformedInput);
        var executionResult = multiTaskWorkflow.executionResult(
            transformedInput,
            jsonPointer,
            jsonPointer.appendProperty("do"),
            workflowDescriptor.definition(),
            workflow.getDo(),
            transformedInput,
            workflowScope,
            aggregationPolicy
        );
        var outputPointer = jsonPointer.appendProperty("output");
        var transformedOutput = transformation.transformed(
            outputPointer,
            workflow.getOutput(),
            executionResult.output(),
            workflowScope.withContext(executionResult.context())
        );
        validation.validate(
            outputPointer,
            workflow.getOutput(),
            transformedOutput
        );
        return transformedOutput;
    }

    private io.serverlessworkflow.api.types.Workflow workflow(
        JsonPointer jsonPointer,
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
                    jsonPointer,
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
            Workflow.newLocalActivityStub(
                WorkflowDefinitionActivity.class
            ).workflowDefinition(chunks[0], chunks[1], chunks[2]),
            args.get(JsonNode.class),
            new DateTimeDescriptor(workflowInfo.getRunStartedTimestampMillis())
        );
    }
}
