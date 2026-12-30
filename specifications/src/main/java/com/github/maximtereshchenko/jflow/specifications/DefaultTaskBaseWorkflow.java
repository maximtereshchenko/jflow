package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.serverlessworkflow.api.types.*;
import io.temporal.workflow.Workflow;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.SequencedMap;
import java.util.stream.Collectors;

public final class DefaultTaskBaseWorkflow implements TaskBaseWorkflow {

    private final SequentialTaskListExecution sequentialTaskListExecution;
    private final Transformation transformation;
    private final Validation validation;
    private final Timeouts timeouts;
    private final SmartExpressions smartExpressions;
    private final FlowDirectives flowDirectives;
    private final ObjectMapper objectMapper;

    public DefaultTaskBaseWorkflow() {
        this.sequentialTaskListExecution = Dependencies.INSTANCE.sequentialTaskListExecution;
        this.transformation = Dependencies.INSTANCE.transformation;
        this.validation = Dependencies.INSTANCE.validation;
        this.timeouts = Dependencies.INSTANCE.timeouts;
        this.smartExpressions = Dependencies.INSTANCE.smartExpressions;
        this.flowDirectives = Dependencies.INSTANCE.flowDirectives;
        this.objectMapper = Dependencies.INSTANCE.objectMapper;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        Task task,
        ExpressionScope expressionScope
    ) {
        var setTask = task.getSetTask();
        if (setTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                setTask,
                expressionScope,
                Workflow.newActivityStub(SetActivity.class)::executionResult
            );
        }
        var callTask = task.getCallTask();
        if (callTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                callTask,
                expressionScope
            );
        }
        var waitTask = task.getWaitTask();
        if (waitTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                waitTask,
                expressionScope,
                Workflow.newChildWorkflowStub(WaitWorkflow.class)::executionResult
            );
        }
        var doTask = task.getDoTask();
        if (doTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                doTask,
                expressionScope,
                Workflow.newChildWorkflowStub(DoWorkflow.class)::executionResult
            );
        }
        var forTask = task.getForTask();
        if (forTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                forTask,
                expressionScope,
                Workflow.newChildWorkflowStub(ForWorkflow.class)::executionResult
            );
        }
        var forkTask = task.getForkTask();
        if (forkTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                forkTask,
                expressionScope,
                Workflow.newChildWorkflowStub(ForkWorkflow.class)::executionResult
            );
        }
        var switchTask = task.getSwitchTask();
        if (switchTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                switchTask,
                expressionScope,
                Workflow.newActivityStub(SwitchActivity.class)::executionResult
            );
        }
        var raiseTask = task.getRaiseTask();
        if (raiseTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                raiseTask,
                expressionScope,
                Workflow.newActivityStub(RaiseActivity.class)::executionResult
            );
        }
        var tryTask = task.getTryTask();
        if (tryTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                tryTask,
                expressionScope,
                Workflow.newChildWorkflowStub(TryWorkflow.class)::executionResult
            );
        }
        var emitTask = task.getEmitTask();
        if (emitTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                emitTask,
                expressionScope,
                Workflow.newActivityStub(EmitActivity.class)::executionResult
            );
        }
        var listenTask = task.getListenTask();
        if (listenTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                listenTask,
                expressionScope,
                Workflow.newChildWorkflowStub(ListenWorkflow.class)::executionResult
            );
        }
        var runTask = task.getRunTask();
        if (runTask != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                runTask,
                expressionScope
            );
        }
        throw new UnsupportedOperationException();
    }

    private <T extends TaskBase> LinkedHashMap<String, Extension> activeExtensions(
        StartedTaskDescriptor startedTaskDescriptor,
        ReusableComponents reusableComponents,
        T taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        return reusableComponents
            .extensions()
            .entrySet()
            .stream()
            .filter(entry -> shouldExtend(entry.getValue(), taskDefinition))
            .filter(entry ->
                isActive(startedTaskDescriptor, entry.getValue(), input, expressionScope)
            )
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    Map.Entry::getValue,
                    (first, _) -> first,
                    LinkedHashMap::new
                )
            );
    }

    private AfterExtensionsResult afterExtensionsResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        CompletedTaskDescriptor completedTaskDescriptor,
        SequencedMap<String, Extension> afterExtensions,
        JsonNode input,
        JsonNode output,
        ExpressionScope expressionScope
    ) {
        var extensionContext = context;
        var extensionOutput = output;
        var extensionScope = expressionScope;
        for (var entry : afterExtensions.entrySet()) {
            var executionResult = sequentialTaskListExecution.executionResult(
                extensionContext,
                completedTaskDescriptor
                    .reference()
                    .appendProperty(entry.getKey())
                    .appendProperty("after"),
                workflowDefinitionId,
                reusableComponents.withNoExtensions(),
                entry.getValue().getAfter(),
                objectMapper.valueToTree(
                    new AfterExtensionInput(input, extensionOutput, completedTaskDescriptor)
                ),
                extensionScope
            );
            extensionContext = executionResult.context();
            extensionScope = extensionScope.withContext(extensionContext);
            if (executionResult.flowDirective() == FlowCommand.EXIT) {
                extensionOutput = executionResult.output();
                extensionScope = extensionScope.withOutput(extensionOutput);
            }
        }
        return new AfterExtensionsResult(extensionContext, extensionOutput, extensionScope);
    }

    private <T extends TaskBase> BeforeExtensionsResult beforeExtensionsResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        T taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var beforeExtensionInput = objectMapper.valueToTree(
            new BeforeExtensionInput(input, startedTaskDescriptor)
        );
        var afterExtensions = new LinkedHashMap<String, Extension>();
        var executionResult = new ExecutionResult(context, input, FlowCommand.CONTINUE);
        var extensionScope = expressionScope;
        for (var entry : activeExtensions(
            startedTaskDescriptor,
            reusableComponents,
            taskDefinition,
            beforeExtensionInput,
            expressionScope
        ).entrySet()) {
            executionResult = sequentialTaskListExecution.executionResult(
                executionResult.context(),
                startedTaskDescriptor
                    .reference()
                    .appendProperty(entry.getKey())
                    .appendProperty("before"),
                workflowDefinitionId,
                reusableComponents.withNoExtensions(),
                entry.getValue().getBefore(),
                beforeExtensionInput,
                extensionScope
            );
            extensionScope = extensionScope.withContext(executionResult.context());
            if (executionResult.flowDirective() == FlowCommand.EXIT) {
                break;
            }
            afterExtensions.putFirst(entry.getKey(), entry.getValue());
        }
        return new BeforeExtensionsResult(executionResult, extensionScope, afterExtensions);
    }

    private boolean enabled(
        TaskBase taskDefinition,
        StartedTaskDescriptor startedTaskDescriptor,
        ExpressionScope expressionScope
    ) {
        var expression = taskDefinition.getIf();
        if (expression == null) {
            return true;
        }
        return smartExpressions.asBoolean(
            startedTaskDescriptor,
            expression,
            startedTaskDescriptor.input(),
            expressionScope
        );
    }

    private <T extends TaskBase> ExecutionResult executionResult(
        BeforeExtensionsResult beforeExtensionsResult,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        T taskDefinition,
        JsonNode input,
        TaskExecution<T> taskExecution
    ) {
        var extensionExecutionResult = beforeExtensionsResult.executionResult();
        if (extensionExecutionResult.flowDirective() == FlowCommand.EXIT) {
            return extensionExecutionResult.withContinuePreferred(FlowCommand.CONTINUE);
        }
        return executionResult(
            extensionExecutionResult.context(),
            workflowDefinitionId,
            reusableComponents,
            startedTaskDescriptor,
            taskDefinition,
            input,
            beforeExtensionsResult.expressionScope(),
            taskExecution
        );
    }

    private ExecutionResult executionResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        CallTask callTask,
        ExpressionScope expressionScope
    ) {
        var callHTTP = callTask.getCallHTTP();
        if (callHTTP != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                callHTTP,
                expressionScope,
                Workflow.newActivityStub(CallHttpActivity.class)::executionResult
            );
        }
        var callFunction = callTask.getCallFunction();
        if (callFunction != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                callFunction,
                expressionScope,
                Workflow.newChildWorkflowStub(CallFunctionWorkflow.class)::executionResult
            );
        }
        throw new UnsupportedOperationException();
    }

    private ExecutionResult executionResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        RunTask runTask,
        ExpressionScope expressionScope
    ) {
        var runTaskConfigurationUnion = runTask.getRun();
        if (runTaskConfigurationUnion.getRunWorkflow() != null) {
            return executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                notStartedTaskDescriptor,
                runTask,
                expressionScope,
                Workflow.newChildWorkflowStub(RunSpecificationWorkflow.class)::executionResult
            );
        }
        throw new UnsupportedOperationException();
    }

    private <T extends TaskBase> ExecutionResult executionResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        T taskDefinition,
        ExpressionScope expressionScope,
        TaskExecution<T> taskExecution
    ) {
        var startedTaskDescriptor = new StartedTaskDescriptor(
            notStartedTaskDescriptor,
            Workflow.getInfo().getRunStartedTimestampMillis()
        );
        var taskScope = expressionScope.with(startedTaskDescriptor);
        if (!enabled(taskDefinition, startedTaskDescriptor, taskScope)) {
            return new ExecutionResult(
                context,
                startedTaskDescriptor.input(),
                FlowCommand.CONTINUE
            );
        }
        validation.validate(startedTaskDescriptor, taskDefinition.getInput());
        var transformedInput = transformation.transformed(
            startedTaskDescriptor,
            taskDefinition.getInput(),
            taskScope
        );
        taskScope = taskScope.withInput(transformedInput);
        var beforeExtensionsResult = beforeExtensionsResult(
            context,
            workflowDefinitionId,
            reusableComponents,
            startedTaskDescriptor,
            taskDefinition,
            transformedInput,
            taskScope
        );
        taskScope = beforeExtensionsResult.expressionScope();
        var executionResult = executionResult(
            beforeExtensionsResult,
            workflowDefinitionId,
            reusableComponents,
            startedTaskDescriptor,
            taskDefinition,
            transformedInput,
            taskExecution
        );
        var completedTaskDescriptor = new CompletedTaskDescriptor(
            startedTaskDescriptor,
            executionResult.output()
        );
        taskScope = taskScope.with(completedTaskDescriptor);
        var transformedOutput = transformation.transformed(
            completedTaskDescriptor,
            taskDefinition.getOutput(),
            executionResult.output(),
            taskScope
        );
        taskScope = taskScope.withOutput(transformedOutput);
        var afterExtensionsResult = afterExtensionsResult(
            executionResult.context(),
            workflowDefinitionId,
            reusableComponents,
            completedTaskDescriptor,
            beforeExtensionsResult.afterExtensions(),
            transformedInput,
            transformedOutput,
            taskScope
        );
        transformedOutput = afterExtensionsResult.output();
        taskScope = afterExtensionsResult.expressionScope();
        validation.validate(completedTaskDescriptor, taskDefinition.getOutput(), transformedOutput);
        var transformedContext = transformation
            .transformed(
                completedTaskDescriptor,
                taskDefinition.getExport(),
                transformedOutput,
                taskScope
            )
            .orElse(afterExtensionsResult.context());
        validation.validate(
            completedTaskDescriptor,
            taskDefinition.getExport(),
            transformedContext
        );
        return new ExecutionResult(
            transformedContext,
            transformedOutput,
            executionResult.flowDirective()
        ).withExitPreferred(flowDirectives.flowDirective(taskDefinition.getThen()));
    }

    private <T extends TaskBase> ExecutionResult executionResult(
        JsonNode context,
        WorkflowDefinitionId workflowDefinitionId,
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        T taskDefinition,
        JsonNode input,
        ExpressionScope expressionScope,
        TaskExecution<T> taskExecution
    ) {
        var taskTimeout = taskDefinition.getTimeout();
        if (taskTimeout == null) {
            return taskExecution.executionResult(
                context,
                workflowDefinitionId,
                reusableComponents,
                taskDefinition,
                startedTaskDescriptor,
                input,
                expressionScope
            );
        }
        return timeouts.execute(
            reusableComponents,
            startedTaskDescriptor,
            taskTimeout.getTaskTimeoutDefinition(),
            taskTimeout.getTaskTimeoutReference(),
            expressionScope,
            () ->
                taskExecution.executionResult(
                    context,
                    workflowDefinitionId,
                    reusableComponents,
                    taskDefinition,
                    startedTaskDescriptor,
                    input,
                    expressionScope
                )
        );
    }

    private boolean isActive(
        StartedTaskDescriptor startedTaskDescriptor,
        Extension extension,
        JsonNode input,
        ExpressionScope expressionScope
    ) {
        var expression = extension.getWhen();
        if (expression == null) {
            return true;
        }
        return smartExpressions.asBoolean(
            startedTaskDescriptor,
            expression,
            input,
            expressionScope
        );
    }

    private <T extends TaskBase> boolean shouldExtend(Extension extension, T taskDefinition) {
        return switch (extension.getExtend()) {
            case CALL -> taskDefinition instanceof CallAsyncAPI ||
                taskDefinition instanceof CallGRPC ||
                taskDefinition instanceof CallHTTP ||
                taskDefinition instanceof CallOpenAPI ||
                taskDefinition instanceof CallA2A ||
                taskDefinition instanceof CallMCP ||
                taskDefinition instanceof CallFunction;
            case COMPOSITE -> taskDefinition instanceof DoTask ||
                taskDefinition instanceof ForkTask;
            case EMIT -> taskDefinition instanceof EmitTask;
            case FOR -> taskDefinition instanceof ForTask;
            case LISTEN -> taskDefinition instanceof ListenTask;
            case RAISE -> taskDefinition instanceof RaiseTask;
            case RUN -> taskDefinition instanceof RunTask;
            case SET -> taskDefinition instanceof SetTask;
            case SWITCH -> taskDefinition instanceof SwitchTask;
            case TRY -> taskDefinition instanceof TryTask;
            case WAIT -> taskDefinition instanceof WaitTask;
            case ALL -> true;
        };
    }

    private record AfterExtensionsResult(
        JsonNode context,
        JsonNode output,
        ExpressionScope expressionScope
    ) {}

    private record BeforeExtensionsResult(
        ExecutionResult executionResult,
        ExpressionScope expressionScope,
        SequencedMap<String, Extension> afterExtensions
    ) {}
}
