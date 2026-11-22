package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class SetTaskTests {

    @Test
    void givenSetTask_thenInputEqualsSetPayload(Workflows workflows)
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
                       "setState": {
                         "set": {
                           "key": "value"
                         }
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(new State(Map.of(), Map.of("key", "value")));
    }
}
