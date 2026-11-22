package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class DataFlowTests {

    @Test
    void givenNoTasks_thenWorkflowOutputEqualsWorkflowInput(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
                """
                {
                   "document": {
                     "dsl": "1.1.0",
                     "namespace": "namespace",
                     "name": "workflow",
                     "version": "1.0.0"
                   },
                   "do": [ ]
                 }
                """,
                Map.of("key", "value")
            )
        ).isEqualTo(Map.of("key", "value"));
    }

    @Test
    void givenTask_thenWorkflowOutputEqualsTaskOutput(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
                       "setTask": {
                         "set": {
                           "key": "value"
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("inputKey", "inputValue")
            )
        ).isEqualTo(Map.of("key", "value"));
    }

    @Test
    void givenChainedTasks_thenInputEqualsPreviousOutput(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
                       "first": {
                         "set": {
                           "first": "value"
                         }
                       }
                     },
                     {
                       "second": {
                         "set": {
                           "second": "other"
                         }
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(Map.of("second", "other"));
    }
}
