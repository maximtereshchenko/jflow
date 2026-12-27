package com.github.maximtereshchenko.jflow.specifications;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.filter.v1.WorkflowTypeFilter;
import io.temporal.api.workflowservice.v1.ListClosedWorkflowExecutionsRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowTargetOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import java.io.IOException;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class ScheduleAfterWorkflowTests {

    @Test
    void givenAfterScheduleWorkflowStarted_thenExternalWorkflowStartedAfterDelay(
        Workflows workflows,
        WorkflowClient workflowClient,
        Worker worker,
        TestWorkflowEnvironment testWorkflowEnvironment
    ) throws IOException {
        workflows.add(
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
            """
        );
        var workflowExecution = WorkflowClient.start(
            workflowClient.newWorkflowStub(
                ScheduleAfterWorkflow.class,
                WorkflowOptions.newBuilder().setTaskQueue(worker.getTaskQueue()).build()
            )::run,
            new WorkflowDefinitionId("namespace", "workflow", "1.0.0"),
            Duration.ofSeconds(30)
        );
        testWorkflowEnvironment.sleep(Duration.ofSeconds(31));
        await().untilAsserted(() -> {
            assertThat(
                workflowClient.fetchHistory(workflowExecution.getWorkflowId()).getEvents()
            ).anySatisfy(historyEvent ->
                assertThat(
                    historyEvent.getTimerStartedEventAttributes().getStartToFireTimeout()
                ).isEqualTo(com.google.protobuf.Duration.newBuilder().setSeconds(30).build())
            );
            assertThat(
                testWorkflowEnvironment
                    .getWorkflowServiceStubs()
                    .blockingStub()
                    .listClosedWorkflowExecutions(
                        ListClosedWorkflowExecutionsRequest.newBuilder()
                            .setTypeFilter(
                                WorkflowTypeFilter.newBuilder()
                                    .setName("namespace:workflow:1.0.0")
                                    .build()
                            )
                            .build()
                    )
                    .getExecutionsList()
            ).isNotEmpty();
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
