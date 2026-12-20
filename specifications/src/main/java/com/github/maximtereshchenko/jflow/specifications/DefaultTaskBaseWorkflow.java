package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.JsonNode;
import io.serverlessworkflow.api.types.CallTask;
import io.serverlessworkflow.api.types.Task;
import io.serverlessworkflow.api.types.TaskBase;
import io.temporal.workflow.Workflow;

public final class DefaultTaskBaseWorkflow implements TaskBaseWorkflow {

    private final Transformation transformation;
    private final Validation validation;
    private final Timeouts timeouts;
    private final SmartExpressions smartExpressions;
    private final FlowDirectives flowDirectives;

    public DefaultTaskBaseWorkflow() {
        this.transformation = Dependencies.INSTANCE.transformation;
        this.validation = Dependencies.INSTANCE.validation;
        this.timeouts = Dependencies.INSTANCE.timeouts;
        this.smartExpressions = Dependencies.INSTANCE.smartExpressions;
        this.flowDirectives = Dependencies.INSTANCE.flowDirectives;
    }

    @Override
    public ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        Task task,
        ExpressionScope expressionScope
    ) {
        var setTask = task.getSetTask();
        if (setTask != null) {
            return executionResult(
                context,
                specificationWorkflowId,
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
                specificationWorkflowId,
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
                specificationWorkflowId,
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
                specificationWorkflowId,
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
                specificationWorkflowId,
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
                specificationWorkflowId,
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
                specificationWorkflowId,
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
                specificationWorkflowId,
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
                specificationWorkflowId,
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
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                emitTask,
                expressionScope,
                Workflow.newActivityStub(EmitActivity.class)::executionResult
            );
        }
        return executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            notStartedTaskDescriptor,
            task.getListenTask(),
            expressionScope,
            Workflow.newChildWorkflowStub(ListenWorkflow.class)::executionResult
        );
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

    private ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
        ReusableComponents reusableComponents,
        NotStartedTaskDescriptor notStartedTaskDescriptor,
        CallTask callTask,
        ExpressionScope expressionScope
    ) {
        var callHTTP = callTask.getCallHTTP();
        if (callHTTP != null) {
            return executionResult(
                context,
                specificationWorkflowId,
                reusableComponents,
                notStartedTaskDescriptor,
                callHTTP,
                expressionScope,
                Workflow.newActivityStub(CallHttpActivity.class)::executionResult
            );
        }
        return executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            notStartedTaskDescriptor,
            callTask.getCallFunction(),
            expressionScope,
            Workflow.newChildWorkflowStub(CallFunctionWorkflow.class)::executionResult
        );
    }

    private <T extends TaskBase> ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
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
        var executionResult = executionResult(
            context,
            specificationWorkflowId,
            reusableComponents,
            startedTaskDescriptor,
            taskDefinition,
            transformedInput,
            taskScope,
            taskExecution
        );
        taskScope = taskScope.with(
            new CompletedTaskDescriptor(startedTaskDescriptor, executionResult.output())
        );
        var transformedOutput = transformation.transformed(
            startedTaskDescriptor,
            taskDefinition.getOutput(),
            executionResult.output(),
            taskScope
        );
        validation.validate(startedTaskDescriptor, taskDefinition.getOutput(), transformedOutput);
        var transformedContext = transformation
            .transformed(
                startedTaskDescriptor,
                taskDefinition.getExport(),
                transformedOutput,
                taskScope.withOutput(transformedOutput)
            )
            .orElse(executionResult.context());
        validation.validate(startedTaskDescriptor, taskDefinition.getExport(), transformedContext);
        return new ExecutionResult(
            transformedContext,
            transformedOutput,
            flowDirectives.propagated(executionResult.flowDirective(), taskDefinition.getThen())
        );
    }

    private <T extends TaskBase> ExecutionResult executionResult(
        JsonNode context,
        SpecificationWorkflowId specificationWorkflowId,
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
                specificationWorkflowId,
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
                    specificationWorkflowId,
                    reusableComponents,
                    taskDefinition,
                    startedTaskDescriptor,
                    input,
                    expressionScope
                )
        );
    }
}
