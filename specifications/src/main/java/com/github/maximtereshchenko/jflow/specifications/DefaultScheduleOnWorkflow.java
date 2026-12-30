package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import io.serverlessworkflow.api.types.ListenTo;
import io.serverlessworkflow.api.types.Schedule;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.workflow.ChildWorkflowCancellationType;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Workflow;

public final class DefaultScheduleOnWorkflow implements ScheduleOnWorkflow {

    private final ObjectMapper objectMapper;

    public DefaultScheduleOnWorkflow() {
        this.objectMapper = Dependencies.INSTANCE.objectMapper;
    }

    @Override
    public void run(
        WorkflowDefinitionId workflowDefinitionId,
        ListenTo listenTo,
        Schedule.ScheduleOnReadAs readAs
    ) {
        var childWorkflowStub = Workflow.newUntypedChildWorkflowStub(
            workflowDefinitionId.toString(),
            ChildWorkflowOptions.newBuilder()
                .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON)
                .setCancellationType(ChildWorkflowCancellationType.ABANDON)
                .build()
        );
        childWorkflowStub.executeAsync(
            Void.class,
            Workflow.newActivityStub(ListenActivity.class)
                .cloudEventDescriptors(
                    new ScheduleDescriptor(),
                    listenTo,
                    NullNode.getInstance(),
                    new ExpressionScope()
                )
                .stream()
                .map(
                    cloudEventDescriptor ->
                        switch (readAs) {
                            case DATA, RAW -> cloudEventDescriptor.data();
                            case ENVELOPE -> objectMapper.valueToTree(cloudEventDescriptor);
                            case null -> cloudEventDescriptor.data();
                        }
                )
                .toList()
        );
        childWorkflowStub.getExecution().get();
        Workflow.continueAsNew(workflowDefinitionId, listenTo, readAs);
    }
}
