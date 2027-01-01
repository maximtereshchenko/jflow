package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.TextNode;
import io.serverlessworkflow.api.types.*;
import io.serverlessworkflow.api.types.Error;
import io.serverlessworkflow.types.Errors;
import io.temporal.common.converter.EncodedValues;
import io.temporal.workflow.DynamicWorkflow;
import io.temporal.workflow.Workflow;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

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
        var reusableComponents = reusableComponents(workflowDescriptor, workflow.getUse());
        var expressionScope = new ExpressionScope()
            .with(workflowDescriptor)
            .withSecrets(reusableComponents.secrets());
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

    private Map<String, AuthenticationPolicyUnion> authenticationPolicies(Use use) {
        var authentications = use.getAuthentications();
        if (authentications == null) {
            return Map.of();
        }
        return authentications.getAdditionalProperties();
    }

    private Map<String, Error> errors(Use use) {
        var errors = use.getErrors();
        if (errors == null) {
            return Map.of();
        }
        return errors.getAdditionalProperties();
    }

    private Map<String, Extension> extensions(Use use) {
        return use
            .getExtensions()
            .stream()
            .collect(
                Collectors.toMap(
                    ExtensionItem::getName,
                    ExtensionItem::getExtension,
                    (first, _) -> first,
                    LinkedHashMap::new
                )
            );
    }

    private JsonNode jsonNode(String value) {
        try {
            return objectMapper.readTree(value);
        } catch (JsonProcessingException _) {
            return TextNode.valueOf(value);
        }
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

    private Map<String, RetryPolicy> retryPolicies(Use use) {
        var useRetries = use.getRetries();
        if (useRetries == null) {
            return Map.of();
        }
        return useRetries.getAdditionalProperties();
    }

    private ReusableComponents reusableComponents(WorkflowDescriptor workflowDescriptor, Use use) {
        if (use == null) {
            return new ReusableComponents(
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of()
            );
        }
        return new ReusableComponents(
            errors(use),
            retryPolicies(use),
            timeouts(use),
            tasks(use),
            extensions(use),
            authenticationPolicies(use),
            secrets(workflowDescriptor, use)
        );
    }

    private Map<String, JsonNode> secrets(WorkflowDescriptor workflowDescriptor, Use use) {
        var secrets = use.getSecrets();
        if (secrets == null) {
            return Map.of();
        }
        return use
            .getSecrets()
            .stream()
            .collect(
                Collectors.toMap(Function.identity(), name ->
                    Workflow.newLocalActivityStub(SecretFileActivity.class)
                        .content(name)
                        .map(this::jsonNode)
                        .orElseThrow(() ->
                            applicationFailures.applicationFailure(
                                new ErrorDescriptor(
                                    Errors.AUTHORIZATION,
                                    workflowDescriptor,
                                    "Secret is not found",
                                    "Secret '%s' is declared but does not exist".formatted(name)
                                )
                            )
                        )
                )
            );
    }

    private Map<String, Task> tasks(Use use) {
        var useFunctions = use.getFunctions();
        if (useFunctions == null) {
            return Map.of();
        }
        return useFunctions.getAdditionalProperties();
    }

    private Map<String, Timeout> timeouts(Use use) {
        var useTimeouts = use.getTimeouts();
        if (useTimeouts == null) {
            return Map.of();
        }
        return useTimeouts.getAdditionalProperties();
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
