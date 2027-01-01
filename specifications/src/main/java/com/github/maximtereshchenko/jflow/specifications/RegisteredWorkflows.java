package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.databind.node.NullNode;
import io.serverlessworkflow.api.types.TimeoutAfter;
import io.serverlessworkflow.api.types.Workflow;
import io.temporal.api.enums.v1.ScheduleOverlapPolicy;
import io.temporal.api.enums.v1.WorkflowIdConflictPolicy;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.schedules.*;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class RegisteredWorkflows {

    private static final Logger LOGGER = LoggerFactory.getLogger(RegisteredWorkflows.class);

    private final DefaultWorkflowDefinitionActivity workflowDefinitionActivity;
    private final Durations durations;
    private final ScheduleClient scheduleClient;
    private final WorkflowClient workflowClient;

    RegisteredWorkflows(
        DefaultWorkflowDefinitionActivity workflowDefinitionActivity,
        Durations durations,
        ScheduleClient scheduleClient,
        WorkflowClient workflowClient
    ) {
        this.workflowDefinitionActivity = workflowDefinitionActivity;
        this.durations = durations;
        this.scheduleClient = scheduleClient;
        this.workflowClient = workflowClient;
    }

    void add(Workflow workflow) {
        workflowDefinitionActivity.add(workflow);
        var schedule = workflow.getSchedule();
        if (schedule == null) {
            return;
        }
        var workflowDefinitionId = new WorkflowDefinitionId(workflow.getDocument());
        var every = schedule.getEvery();
        if (every != null) {
            createScheduleIfNotExists(
                workflowDefinitionId,
                List.of(new ScheduleIntervalSpec(duration(every))),
                List.of()
            );
        }
        var cron = schedule.getCron();
        if (cron != null) {
            createScheduleIfNotExists(workflowDefinitionId, List.of(), List.of(cron));
        }
        var after = schedule.getAfter();
        if (after != null) {
            WorkflowClient.start(
                workflowClient.newWorkflowStub(
                    ScheduleAfterWorkflow.class,
                    workflowOptions(workflowDefinitionId)
                )::run,
                workflowDefinitionId,
                duration(after)
            );
        }
        var listenTo = schedule.getOn();
        if (listenTo != null) {
            WorkflowClient.start(
                workflowClient.newWorkflowStub(
                    ScheduleOnWorkflow.class,
                    workflowOptions(workflowDefinitionId)
                )::run,
                workflowDefinitionId,
                listenTo,
                schedule.getRead()
            );
        }
    }

    private void createSchedule(
        WorkflowDefinitionId workflowDefinitionId,
        List<ScheduleIntervalSpec> intervals,
        List<String> cronExpressions
    ) {
        scheduleClient.createSchedule(
            workflowDefinitionId.toString(),
            Schedule.newBuilder()
                .setAction(
                    ScheduleActionStartWorkflow.newBuilder()
                        .setWorkflowType(workflowDefinitionId.toString())
                        .build()
                )
                .setPolicy(
                    SchedulePolicy.newBuilder()
                        .setOverlap(ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
                        .build()
                )
                .setSpec(
                    ScheduleSpec.newBuilder()
                        .setIntervals(intervals)
                        .setCronExpressions(cronExpressions)
                        .build()
                )
                .build(),
            ScheduleOptions.newBuilder().setTriggerImmediately(true).build()
        );
    }

    private void createScheduleIfNotExists(
        WorkflowDefinitionId workflowDefinitionId,
        List<ScheduleIntervalSpec> intervals,
        List<String> cronExpressions
    ) {
        try {
            createSchedule(workflowDefinitionId, intervals, cronExpressions);
        } catch (ScheduleAlreadyRunningException e) {
            LOGGER.debug("Schedule is already running", e);
        }
    }

    private Duration duration(TimeoutAfter timeoutAfter) {
        return durations
            .duration(
                new ScheduleDescriptor(),
                timeoutAfter,
                NullNode.getInstance(),
                new ExpressionScope()
            )
            .orElseThrow();
    }

    private WorkflowOptions workflowOptions(WorkflowDefinitionId workflowDefinitionId) {
        return WorkflowOptions.newBuilder()
            .setWorkflowId(workflowDefinitionId.toString())
            .setWorkflowIdConflictPolicy(
                WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
            )
            .build();
    }
}
