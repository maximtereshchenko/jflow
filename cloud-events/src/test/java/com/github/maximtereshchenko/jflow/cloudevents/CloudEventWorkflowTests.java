package com.github.maximtereshchenko.jflow.cloudevents;

import static org.assertj.core.api.Assertions.assertThat;

import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.common.converter.DataConverter;
import io.temporal.common.converter.DefaultDataConverter;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.testing.TestWorkflowExtension;
import io.temporal.workflowstreams.WorkflowStreamClient;
import io.temporal.workflowstreams.WorkflowStreamItem;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

final class CloudEventWorkflowTests {

    private final DataConverter dataConverter = DefaultDataConverter.newDefaultInstance();
    private final String taskQueue = "cloud-events";
    private final String workflowId = "cloud-events";

    @RegisterExtension
    private final TestWorkflowExtension testWorkflowExtension = TestWorkflowExtension.newBuilder()
        .setWorkflowClientOptions(
            WorkflowClientOptions.newBuilder()
                .setPlugins(new CloudEventsPlugin(taskQueue, workflowId))
                .build()
        )
        .setDoNotStart(true)
        .build();

    @Test
    void givenCloudEventsInDifferentTopics_thenSubscriberReceivesOnlyEventsFromItsTopic(
        WorkflowClient workflowClient
    ) {
        try (
            var workflowStreamClient = WorkflowStreamClient.newInstance(workflowClient, workflowId);
            var subscription = workflowStreamClient.topic("orders").subscribe(0)
        ) {
            workflowStreamClient.topic("orders").publish("com.example.order.created.v1");
            workflowStreamClient.topic("payments").publish("com.example.payment.settled.v1");
            workflowStreamClient.topic("orders").publish("com.example.order.shipped.v1");
            workflowStreamClient.flush();
            assertThat(event(subscription.next())).isEqualTo("com.example.order.created.v1");
            assertThat(event(subscription.next())).isEqualTo("com.example.order.shipped.v1");
        }
    }

    @Test
    void givenMultiplePublishedCloudEvents_thenSubscriberReceivesThemInPublicationOrder(
        WorkflowClient workflowClient
    ) {
        try (
            var workflowStreamClient = WorkflowStreamClient.newInstance(workflowClient, workflowId);
            var subscription = workflowStreamClient.topic("orders").subscribe(0)
        ) {
            workflowStreamClient.topic("orders").publish("com.example.order.created.v1");
            workflowStreamClient.topic("orders").publish("com.example.order.paid.v1");
            workflowStreamClient.topic("orders").publish("com.example.order.shipped.v1");
            workflowStreamClient.flush();
            assertThat(event(subscription.next())).isEqualTo("com.example.order.created.v1");
            assertThat(event(subscription.next())).isEqualTo("com.example.order.paid.v1");
            assertThat(event(subscription.next())).isEqualTo("com.example.order.shipped.v1");
        }
    }

    @Test
    void givenMultipleSubscribers_thenEachSubscriberReceivesPublishedCloudEvent(
        WorkflowClient workflowClient
    ) {
        try (
            var workflowStreamClient = WorkflowStreamClient.newInstance(workflowClient, workflowId);
            var firstSubscription = workflowStreamClient.topic("orders").subscribe(0);
            var secondSubscription = workflowStreamClient.topic("orders").subscribe(0)
        ) {
            workflowStreamClient.topic("orders").publish("com.example.order.created.v1");
            workflowStreamClient.flush();
            assertThat(event(firstSubscription.next())).isEqualTo("com.example.order.created.v1");
            assertThat(event(secondSubscription.next())).isEqualTo("com.example.order.created.v1");
        }
    }

    @Test
    void givenPublishedCloudEvent_thenSubscriberReceivesIt(WorkflowClient workflowClient) {
        try (
            var workflowStreamClient = WorkflowStreamClient.newInstance(workflowClient, workflowId);
            var subscription = workflowStreamClient.topic("orders").subscribe(0)
        ) {
            workflowStreamClient.topic("orders").publish("com.example.order.created.v1");
            workflowStreamClient.flush();
            assertThat(event(subscription.next())).isEqualTo("com.example.order.created.v1");
        }
    }

    @Test
    void givenSubscriberWaitingForCloudEvents_thenSubscriberReceivesEventPublishedLater(
        WorkflowClient workflowClient
    ) {
        try (
            var workflowStreamClient = WorkflowStreamClient.newInstance(workflowClient, workflowId);
            var subscription = workflowStreamClient.topic("orders").subscribe(0)
        ) {
            workflowStreamClient.topic("orders").publish("com.example.order.created.v1");
            workflowStreamClient.flush();
            assertThat(event(subscription.next())).isEqualTo("com.example.order.created.v1");
            workflowStreamClient.topic("orders").publish("com.example.order.paid.v1");
            workflowStreamClient.flush();
            assertThat(event(subscription.next())).isEqualTo("com.example.order.paid.v1");
        }
    }

    @BeforeEach
    void setUp(TestWorkflowEnvironment testWorkflowEnvironment) {
        testWorkflowEnvironment.newWorker(taskQueue);
        testWorkflowEnvironment.start();
    }

    private String event(WorkflowStreamItem item) {
        return dataConverter.fromPayload(item.getPayload(), String.class, String.class);
    }
}
