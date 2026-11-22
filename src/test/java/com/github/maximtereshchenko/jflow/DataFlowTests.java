package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class DataFlowTests {

    @Test
    void givenWorkflowInput_thenContextEqualsWorkflowInput(Workflows workflows)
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
        ).isEqualTo(new State(Map.of("key", "value"), Map.of("key", "value")));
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
        ).isEqualTo(new State(Map.of(), Map.of("second", "other")));
    }
}
