package com.github.maximtereshchenko.jflow.cloudevents;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInfo;
import io.temporal.workflowstreams.WireItem;
import io.temporal.workflowstreams.WorkflowStream;
import io.temporal.workflowstreams.WorkflowStreamState;
import java.time.Duration;
import java.util.function.Function;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

final class DefaultCloudEventWorkflowTests {

    private final WorkflowStreamState initialState = new WorkflowStreamState();
    private final WorkflowStream workflowStream = mock();
    private final WorkflowInfo workflowInfo = mock();
    private final ArgumentCaptor<Supplier<Boolean>> unblockCondition = ArgumentCaptor.captor();
    private final ArgumentCaptor<Function<WorkflowStreamState, Object[]>> continueAsNewArguments =
        ArgumentCaptor.captor();
    private final MockedStatic<Workflow> workflow = mockStatic();
    private final MockedStatic<WorkflowStream> workflowStreams = mockStatic();
    private CloudEventWorkflow cloudEventWorkflow;

    @Test
    void givenContinueAsNewNotSuggested_thenWorkflowKeepsWaiting() {
        when(workflowStream.getState(Duration.ofMinutes(15))).thenReturn(state(0, 0));
        when(workflowInfo.isContinueAsNewSuggested()).thenReturn(false);
        cloudEventWorkflow.start(initialState);
        workflow.verify(() -> Workflow.await(unblockCondition.capture()));
        assertThat(unblockCondition.getValue().get()).isFalse();
    }

    @Test
    void givenContinueAsNewSuggested_thenWorkflowStopsWaiting() {
        when(workflowStream.getState(Duration.ofMinutes(15))).thenReturn(state(0, 0));
        when(workflowInfo.isContinueAsNewSuggested()).thenReturn(true);
        cloudEventWorkflow.start(initialState);
        workflow.verify(() -> Workflow.await(unblockCondition.capture()));
        assertThat(unblockCondition.getValue().get()).isTrue();
    }

    @Test
    void givenLogLongerThanRetentionLimit_thenOldestEventsAreTruncated() {
        when(workflowStream.getState(Duration.ofMinutes(15))).thenReturn(state(10, 1500));
        cloudEventWorkflow.start(initialState);
        verify(workflowStream).truncate(510);
    }

    @Test
    void givenTruncatedState_thenWorkflowContinuesAsNewWithIt() {
        when(workflowStream.getState(Duration.ofMinutes(15))).thenReturn(state(0, 0));
        var truncatedState = state(5, 1);
        cloudEventWorkflow.start(initialState);
        verify(workflowStream).continueAsNew(continueAsNewArguments.capture());
        assertThat(continueAsNewArguments.getValue().apply(truncatedState)).containsExactly(
            truncatedState
        );
    }

    @BeforeEach
    void setUp() {
        workflow.when(Workflow::getInfo).thenReturn(workflowInfo);
        workflowStreams
            .when(() -> WorkflowStream.newInstance(any(WorkflowStreamState.class)))
            .thenReturn(workflowStream);
        cloudEventWorkflow = new DefaultCloudEventWorkflow(initialState);
    }

    private WorkflowStreamState state(long baseOffset, int size) {
        var state = new WorkflowStreamState();
        state.baseOffset = baseOffset;
        for (var i = 0; i < size; i++) {
            state.log.add(new WireItem("events", "event", baseOffset + i));
        }
        return state;
    }
}
