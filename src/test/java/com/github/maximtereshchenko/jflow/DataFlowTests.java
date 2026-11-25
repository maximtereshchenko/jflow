package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class DataFlowTests {

    @Test
    void givenNoTasks_thenWorkflowOutputEqualsWorkflowInput(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.execution(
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
        ).isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenTask_thenWorkflowOutputEqualsTaskOutput(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.execution(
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
        ).isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenChainedTasks_thenInputEqualsPreviousOutput(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.execution(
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
        ).isEqualTo(new Execution(Map.of("second", "other"), List.of()));
    }

    @Test
    void givenSkippedTask_thenNextTaskInputEqualsSkippedTaskInput(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.execution(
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
                           "key": "first",
                           "run": false
                         }
                       }
                     },
                     {
                       "second": {
                         "if": "${ .run }",
                         "set": {
                           "key": "second"
                         }
                       }
                     },
                     {
                       "third": {
                         "set": {
                           "result": "${ .key }"
                         }
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(new Execution(Map.of("result", "first"), List.of()));
    }

    @Test
    void givenIfOnPreviousOutput_thenIfIsEvaluatedAgainstRawTaskInput(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.execution(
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
                           "run": false
                         }
                       }
                     },
                     {
                       "second": {
                         "if": "${ .run }",
                         "set": {
                           "ran": true
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("run", true)
            )
        ).isEqualTo(new Execution(Map.of("run", false), List.of()));
    }

    @Test
    void givenIfOnContext_thenIfIsEvaluatedAgainstContext(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.execution(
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
                           "run": false
                         }
                       }
                     },
                     {
                       "second": {
                         "if": "${ $context.run }",
                         "set": {
                           "ran": true
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("run", true)
            )
        ).isEqualTo(new Execution(Map.of("ran", true), List.of()));
    }

    @Test
    void givenIfOnWorkflowInput_thenIfIsEvaluatedAgainstRawWorkflowInput(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.execution(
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
                           "run": false
                         }
                       }
                     },
                     {
                       "second": {
                         "if": "${ $workflow.input.run }",
                         "set": {
                           "ran": true
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("run", true)
            )
        ).isEqualTo(new Execution(Map.of("ran", true), List.of()));
    }

    @Test
    void givenInputFromOnPreviousOutput_thenFromIsEvaluatedAgainstRawTaskInput(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.execution(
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
                           "wrapped": {
                             "key": "first"
                           }
                         }
                       }
                     },
                     {
                       "second": {
                         "input": {
                           "from": "${ .wrapped }"
                         },
                         "set": {
                           "result": "${ .key }"
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("wrapped", Map.of("key", "input"))
            )
        ).isEqualTo(new Execution(Map.of("result", "first"), List.of()));
    }

    @Test
    void givenInputFromOnContext_thenFromIsEvaluatedAgainstContext(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.execution(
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
                           "key": "first"
                         }
                       }
                     },
                     {
                       "second": {
                         "input": {
                           "from": "${ $context }"
                         },
                         "set": {
                           "result": "${ .key }"
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("key", "value")
            )
        ).isEqualTo(new Execution(Map.of("result", "value"), List.of()));
    }

    @Test
    void givenIfAndInputFrom_thenIfIsEvaluatedAgainstRawInput(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.execution(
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
                       "setValue": {
                         "if": "${ .run }",
                         "input": {
                           "from": "${ .nested }"
                         },
                         "set": {
                           "ran": "${ .run }"
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("run", true, "nested", Map.of("run", false))
            )
        ).isEqualTo(new Execution(Map.of("ran", false), List.of()));
    }
}
