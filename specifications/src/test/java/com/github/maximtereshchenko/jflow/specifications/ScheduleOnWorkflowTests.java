package com.github.maximtereshchenko.jflow.specifications;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.grpc.StatusRuntimeException;
import io.serverlessworkflow.api.types.Schedule;
import io.serverlessworkflow.api.types.Workflow;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.workflow.v1.WorkflowExecutionInfo;
import io.temporal.api.workflowservice.v1.ListClosedWorkflowExecutionsRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowTargetOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.semver4j.Semver;

@ExtendWith(JFlowExtension.class)
final class ScheduleOnWorkflowTests {

    static Stream<Arguments> readAs() {
        var dataSchema = """
        {
          "type": "object",
          "required": [
            "orderId"
          ],
          "properties": {
            "orderId": {
              "type": "string"
            }
          },
          "not": {
            "required": [
              "specversion"
            ]
          }
        }
        """;
        return Stream.of(
            Arguments.of(Schedule.ScheduleOnReadAs.DATA, dataSchema),
            Arguments.of(Schedule.ScheduleOnReadAs.RAW, dataSchema),
            Arguments.of(
                Schedule.ScheduleOnReadAs.ENVELOPE,
                """
                {
                  "type": "object",
                  "required": [
                    "specversion",
                    "id",
                    "source",
                    "type",
                    "data"
                  ],
                  "properties": {
                    "type": {
                      "const": "com.example.order.created.v1"
                    },
                    "data": {
                      "type": "object",
                      "required": [
                        "orderId"
                      ],
                      "properties": {
                        "orderId": {
                          "type": "string"
                        }
                      }
                    }
                  }
                }
                """
            )
        );
    }

    @Test
    void givenOnScheduleWithoutRead_thenTargetWorkflowStartedWithEventsData(
        Workflows workflows,
        WorkflowClient workflowClient,
        Worker worker,
        TestWorkflowEnvironment testWorkflowEnvironment
    ) throws IOException {
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "namespace",
                    "name": "emitter",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "emitFirst": {
                        "emit": {
                          "event": {
                            "with": {
                              "source": "/orders",
                              "type": "com.example.order.created.v1",
                              "data": {
                                "orderId": "ord-1"
                              }
                            }
                          }
                        }
                      }
                    },
                    {
                      "emitSecond": {
                        "emit": {
                          "event": {
                            "with": {
                              "source": "/orders",
                              "type": "com.example.order.created.v1",
                              "data": {
                                "orderId": "ord-2"
                              }
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        var definition = """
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
            }
          },
          "input": {
            "schema": {
              "format": "json",
              "document": {
                "type": "array",
                "minItems": 1,
                "items": {
                  "type": "object",
                  "required": [
                    "orderId"
                  ],
                  "properties": {
                    "orderId": {
                      "type": "string"
                    }
                  },
                  "not": {
                    "required": [
                      "specversion"
                    ]
                  }
                }
              }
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
        """;
        workflows.add(definition);
        var schedule = Dependencies.INSTANCE.objectMapper
            .readValue(definition, Workflow.class)
            .getSchedule();
        var workflowExecution = WorkflowClient.start(
            workflowClient.newWorkflowStub(
                ScheduleOnWorkflow.class,
                WorkflowOptions.newBuilder().setTaskQueue(worker.getTaskQueue()).build()
            )::run,
            new WorkflowDefinitionId("namespace", "workflow", new Semver("1.0.0")),
            schedule.getOn(),
            schedule.getRead()
        );
        await()
            .ignoreException(StatusRuntimeException.class)
            .untilAsserted(() -> {
                assertThat(
                    testWorkflowEnvironment
                        .getWorkflowServiceStubs()
                        .blockingStub()
                        .listClosedWorkflowExecutions(
                            ListClosedWorkflowExecutionsRequest.getDefaultInstance()
                        )
                        .getExecutionsList()
                        .stream()
                        .filter(info -> info.getType().getName().equals("namespace:workflow:1.0.0"))
                )
                    .hasSizeGreaterThan(1)
                    .extracting(WorkflowExecutionInfo::getStatus)
                    .containsOnly(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
                var metadata = workflowClient
                    .newUntypedWorkflowStub(
                        WorkflowTargetOptions.newBuilder()
                            .setWorkflowId(workflowExecution.getWorkflowId())
                            .build()
                    )
                    .describe();
                assertThat(metadata.getExecution().getRunId()).isNotEqualTo(
                    workflowExecution.getRunId()
                );
                assertThat(metadata.getStatus()).isEqualTo(
                    WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING
                );
            });
    }

    @Test
    void givenOnScheduleWorkflowContinuedAsNew_thenTargetWorkflowStartedAndAbandonedBeforeEachContinueAsNew(
        Workflows workflows,
        WorkflowClient workflowClient,
        Worker worker
    ) throws IOException {
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "namespace",
                    "name": "emitter",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "emitFirst": {
                        "emit": {
                          "event": {
                            "with": {
                              "source": "/orders",
                              "type": "com.example.order.created.v1",
                              "data": {
                                "orderId": "ord-1"
                              }
                            }
                          }
                        }
                      }
                    },
                    {
                      "emitSecond": {
                        "emit": {
                          "event": {
                            "with": {
                              "source": "/orders",
                              "type": "com.example.order.created.v1",
                              "data": {
                                "orderId": "ord-2"
                              }
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        var definition = """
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
        """;
        workflows.add(definition);
        var schedule = Dependencies.INSTANCE.objectMapper
            .readValue(definition, Workflow.class)
            .getSchedule();
        var workflowExecution = WorkflowClient.start(
            workflowClient.newWorkflowStub(
                ScheduleOnWorkflow.class,
                WorkflowOptions.newBuilder().setTaskQueue(worker.getTaskQueue()).build()
            )::run,
            new WorkflowDefinitionId("namespace", "workflow", new Semver("1.0.0")),
            schedule.getOn(),
            schedule.getRead()
        );
        await().until(() ->
            workflowClient
                .fetchHistory(workflowExecution.getWorkflowId(), workflowExecution.getRunId())
                .getLastEvent()
                .hasWorkflowExecutionContinuedAsNewEventAttributes()
        );
        var events = workflowClient
            .fetchHistory(workflowExecution.getWorkflowId(), workflowExecution.getRunId())
            .getEvents();
        assertThat(events)
            .extracting(HistoryEvent::getEventType)
            .containsSubsequence(
                EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
                EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
            );
        assertThat(events)
            .filteredOn(HistoryEvent::hasStartChildWorkflowExecutionInitiatedEventAttributes)
            .singleElement()
            .extracting(event ->
                event
                    .getStartChildWorkflowExecutionInitiatedEventAttributes()
                    .getParentClosePolicy()
            )
            .isEqualTo(ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON);
    }

    @ParameterizedTest
    @MethodSource("readAs")
    void givenOnScheduleWorkflowStarted_thenTargetWorkflowStartedWithEventsReadAccordingly(
        Schedule.ScheduleOnReadAs readAs,
        String itemSchema,
        Workflows workflows,
        WorkflowClient workflowClient,
        Worker worker,
        TestWorkflowEnvironment testWorkflowEnvironment
    ) throws IOException {
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "namespace",
                    "name": "emitter",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "emitFirst": {
                        "emit": {
                          "event": {
                            "with": {
                              "source": "/orders",
                              "type": "com.example.order.created.v1",
                              "data": {
                                "orderId": "ord-1"
                              }
                            }
                          }
                        }
                      }
                    },
                    {
                      "emitSecond": {
                        "emit": {
                          "event": {
                            "with": {
                              "source": "/orders",
                              "type": "com.example.order.created.v1",
                              "data": {
                                "orderId": "ord-2"
                              }
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        var definition = """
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
            "read": "%s"
          },
          "input": {
            "schema": {
              "format": "json",
              "document": {
                "type": "array",
                "minItems": 1,
                "items": %s
              }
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
        """.formatted(readAs, itemSchema);
        workflows.add(definition);
        var schedule = Dependencies.INSTANCE.objectMapper
            .readValue(definition, Workflow.class)
            .getSchedule();
        var workflowExecution = WorkflowClient.start(
            workflowClient.newWorkflowStub(
                ScheduleOnWorkflow.class,
                WorkflowOptions.newBuilder().setTaskQueue(worker.getTaskQueue()).build()
            )::run,
            new WorkflowDefinitionId("namespace", "workflow", new Semver("1.0.0")),
            schedule.getOn(),
            schedule.getRead()
        );
        await()
            .ignoreException(StatusRuntimeException.class)
            .untilAsserted(() -> {
                assertThat(
                    testWorkflowEnvironment
                        .getWorkflowServiceStubs()
                        .blockingStub()
                        .listClosedWorkflowExecutions(
                            ListClosedWorkflowExecutionsRequest.getDefaultInstance()
                        )
                        .getExecutionsList()
                        .stream()
                        .filter(info -> info.getType().getName().equals("namespace:workflow:1.0.0"))
                )
                    .hasSizeGreaterThan(1)
                    .extracting(WorkflowExecutionInfo::getStatus)
                    .containsOnly(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
                var metadata = workflowClient
                    .newUntypedWorkflowStub(
                        WorkflowTargetOptions.newBuilder()
                            .setWorkflowId(workflowExecution.getWorkflowId())
                            .build()
                    )
                    .describe();
                assertThat(metadata.getExecution().getRunId()).isNotEqualTo(
                    workflowExecution.getRunId()
                );
                assertThat(metadata.getStatus()).isEqualTo(
                    WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING
                );
            });
    }
}
