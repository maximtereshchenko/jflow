package com.github.maximtereshchenko.jflow.specifications;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentCaptor.captor;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.NullNode;
import io.serverlessworkflow.api.types.ListenTo;
import io.serverlessworkflow.api.types.Workflow;
import io.temporal.api.enums.v1.ScheduleOverlapPolicy;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.schedules.*;
import io.temporal.workflow.Functions;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.semver4j.Semver;

final class RegisteredWorkflowsTests {

    private final DefaultWorkflowDefinitionActivity workflowDefinitionActivity = mock();
    private final Durations durations = mock();
    private final ScheduleClient scheduleClient = mock();
    private final WorkflowClient workflowClient = mock();
    private final RegisteredWorkflows registeredWorkflows = new RegisteredWorkflows(
        workflowDefinitionActivity,
        durations,
        scheduleClient,
        workflowClient
    );
    private final ArgumentCaptor<Schedule> scheduleCaptor = captor();
    private final ArgumentCaptor<ScheduleOptions> scheduleOptionsCaptor = captor();
    private final ScheduleAfterWorkflow scheduleAfterWorkflow = mock();
    private final ScheduleOnWorkflow scheduleOnWorkflow = mock();

    @Test
    void givenNoSchedule_thenWorkflowRegistered() throws IOException {
        var workflow = Dependencies.INSTANCE.objectMapper.readValue(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "do": [
                {
                  "task": {
                    "set": ""
                  }
                }
              ]
            }
            """,
            Workflow.class
        );
        registeredWorkflows.add(workflow);
        verify(workflowDefinitionActivity).add(workflow);
        verifyNoInteractions(scheduleClient);
    }

    @Test
    void givenScheduleAfter_thenWorkflowScheduled() throws IOException {
        try (var workflowClientStatic = Mockito.<WorkflowClient>mockStatic()) {
            when(
                durations.duration(
                    eq(new ScheduleDescriptor()),
                    any(),
                    eq(NullNode.getInstance()),
                    eq(new ExpressionScope())
                )
            ).thenReturn(Optional.of(Duration.ofSeconds(10)));
            when(
                workflowClient.newWorkflowStub(
                    eq(ScheduleAfterWorkflow.class),
                    any(WorkflowOptions.class)
                )
            ).thenReturn(scheduleAfterWorkflow);
            workflowClientStatic
                .when(() ->
                    WorkflowClient.start(
                        ArgumentMatchers.<Functions.Proc2<WorkflowDefinitionId, Duration>>any(),
                        any(),
                        any()
                    )
                )
                .thenAnswer(invocation -> {
                    invocation
                        .<Functions.Proc2<WorkflowDefinitionId, Duration>>getArgument(0)
                        .apply(invocation.getArgument(1), invocation.getArgument(2));
                    return null;
                });
            var workflow = Dependencies.INSTANCE.objectMapper.readValue(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "namespace",
                    "name": "workflow",
                    "version": "1.0.0"
                  },
                  "schedule": {
                    "after": {
                      "seconds": 10
                    }
                  },
                  "do": [
                    {
                      "task": {
                        "set": ""
                      }
                    }
                  ]
                }
                """,
                Workflow.class
            );
            registeredWorkflows.add(workflow);
            verify(workflowDefinitionActivity).add(workflow);
            verifyNoInteractions(scheduleClient);
            verify(scheduleAfterWorkflow).run(
                new WorkflowDefinitionId("namespace", "workflow", Semver.create(1, 0, 0)),
                Duration.ofSeconds(10)
            );
        }
    }

    @Test
    void givenScheduleCron_thenWorkflowScheduled() throws IOException {
        var workflow = Dependencies.INSTANCE.objectMapper.readValue(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "schedule": {
                "cron": "0 0 * * *"
              },
              "do": [
                {
                  "task": {
                    "set": ""
                  }
                }
              ]
            }
            """,
            Workflow.class
        );
        registeredWorkflows.add(workflow);
        verify(workflowDefinitionActivity).add(workflow);
        verifyNoInteractions(durations);
        verify(scheduleClient).createSchedule(
            eq("namespace:workflow:1.0.0"),
            scheduleCaptor.capture(),
            scheduleOptionsCaptor.capture()
        );
        assertThat(scheduleCaptor.getValue())
            .usingRecursiveComparison()
            .isEqualTo(
                Schedule.newBuilder()
                    .setAction(
                        ScheduleActionStartWorkflow.newBuilder()
                            .setWorkflowType("namespace:workflow:1.0.0")
                            .build()
                    )
                    .setPolicy(
                        SchedulePolicy.newBuilder()
                            .setOverlap(ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
                            .build()
                    )
                    .setSpec(
                        ScheduleSpec.newBuilder()
                            .setIntervals(List.of())
                            .setCronExpressions(List.of("0 0 * * *"))
                            .build()
                    )
                    .build()
            );
        assertThat(scheduleOptionsCaptor.getValue())
            .usingRecursiveComparison()
            .isEqualTo(ScheduleOptions.newBuilder().setTriggerImmediately(true).build());
    }

    @Test
    void givenScheduleEvery_thenWorkflowScheduled() throws IOException {
        when(
            durations.duration(
                eq(new ScheduleDescriptor()),
                any(),
                eq(NullNode.getInstance()),
                eq(new ExpressionScope())
            )
        ).thenReturn(Optional.of(Duration.ofSeconds(30)));
        var workflow = Dependencies.INSTANCE.objectMapper.readValue(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "schedule": {
                "every": {
                  "seconds": 30
                }
              },
              "do": [
                {
                  "task": {
                    "set": ""
                  }
                }
              ]
            }
            """,
            Workflow.class
        );
        registeredWorkflows.add(workflow);
        verify(workflowDefinitionActivity).add(workflow);
        verify(scheduleClient).createSchedule(
            eq("namespace:workflow:1.0.0"),
            scheduleCaptor.capture(),
            scheduleOptionsCaptor.capture()
        );
        assertThat(scheduleCaptor.getValue())
            .usingRecursiveComparison()
            .isEqualTo(
                Schedule.newBuilder()
                    .setAction(
                        ScheduleActionStartWorkflow.newBuilder()
                            .setWorkflowType("namespace:workflow:1.0.0")
                            .build()
                    )
                    .setPolicy(
                        SchedulePolicy.newBuilder()
                            .setOverlap(ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
                            .build()
                    )
                    .setSpec(
                        ScheduleSpec.newBuilder()
                            .setIntervals(List.of(new ScheduleIntervalSpec(Duration.ofSeconds(30))))
                            .setCronExpressions(List.of())
                            .build()
                    )
                    .build()
            );
        assertThat(scheduleOptionsCaptor.getValue())
            .usingRecursiveComparison()
            .isEqualTo(ScheduleOptions.newBuilder().setTriggerImmediately(true).build());
    }

    @Test
    void givenScheduleOn_thenWorkflowScheduled() throws IOException {
        try (var workflowClientStatic = Mockito.<WorkflowClient>mockStatic()) {
            when(
                workflowClient.newWorkflowStub(
                    eq(ScheduleOnWorkflow.class),
                    any(WorkflowOptions.class)
                )
            ).thenReturn(scheduleOnWorkflow);
            workflowClientStatic
                .when(() ->
                    WorkflowClient.start(
                        ArgumentMatchers.<
                            Functions.Proc3<
                                WorkflowDefinitionId,
                                ListenTo,
                                io.serverlessworkflow.api.types.Schedule.ScheduleOnReadAs
                            >
                        >any(),
                        any(),
                        any(),
                        any()
                    )
                )
                .thenAnswer(invocation -> {
                    invocation
                        .<
                            Functions.Proc3<
                                WorkflowDefinitionId,
                                ListenTo,
                                io.serverlessworkflow.api.types.Schedule.ScheduleOnReadAs
                            >
                        >getArgument(0)
                        .apply(
                            invocation.getArgument(1),
                            invocation.getArgument(2),
                            invocation.getArgument(3)
                        );
                    return null;
                });
            var workflow = Dependencies.INSTANCE.objectMapper.readValue(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "namespace",
                    "name": "workflow",
                    "version": "1.0.0"
                  },
                  "schedule": {
                    "on": {
                      "one": {
                        "with": {
                          "type": "com.example.order.created.v1"
                        }
                      }
                    },
                    "read": "data"
                  },
                  "do": [
                    {
                      "task": {
                        "set": ""
                      }
                    }
                  ]
                }
                """,
                Workflow.class
            );
            registeredWorkflows.add(workflow);
            verify(workflowDefinitionActivity).add(workflow);
            verifyNoInteractions(scheduleClient);
            var schedule = workflow.getSchedule();
            verify(scheduleOnWorkflow).run(
                new WorkflowDefinitionId("namespace", "workflow", Semver.create(1, 0, 0)),
                schedule.getOn(),
                schedule.getRead()
            );
        }
    }
}
