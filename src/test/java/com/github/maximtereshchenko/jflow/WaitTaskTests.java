package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class WaitTaskTests {

    @Test
    void givenInlineDuration_thenTimerEqualsDuration(Workflows workflows)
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
                       "waitAWhile": {
                         "wait": {
                           "days": 1,
                           "hours": 2,
                           "minutes": 3,
                           "seconds": 4,
                           "milliseconds": 5
                         }
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(
            new Execution(
                Map.of(),
                List.of(
                    Duration.ofDays(1)
                        .plusHours(2)
                        .plusMinutes(3)
                        .plusSeconds(4)
                        .plusMillis(5)
                )
            )
        );
    }

    @Test
    void givenIsoLiteralDuration_thenTimerEqualsDuration(Workflows workflows)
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
                       "waitAWhile": {
                         "wait": "PT2H15M30S"
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(
            new Execution(Map.of(), List.of(Duration.parse("PT2H15M30S")))
        );
    }

    @Test
    void givenExpressionDuration_thenTimerEqualsDuration(Workflows workflows)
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
                       "waitAWhile": {
                         "wait":  "${ .delay }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("delay", "PT5S")
            )
        ).isEqualTo(
            new Execution(
                Map.of("delay", "PT5S"),
                List.of(Duration.parse("PT5S"))
            )
        );
    }

    @Test
    void givenPartialInlineDuration_thenMissingFieldsAreZero(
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
                       "waitAWhile": {
                         "wait": {
                           "seconds": 30
                         }
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(new Execution(Map.of(), List.of(Duration.ofSeconds(30))));
    }

    @Test
    void givenZeroDuration_thenNoTimerIsStarted(Workflows workflows)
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
                       "waitAWhile": {
                         "wait": {
                           "seconds": 0
                         }
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(new Execution(Map.of(), List.of()));
    }

    @Test
    void givenWait_thenOutputEqualsInput(Workflows workflows)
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
                       "waitAWhile": {
                         "wait": {
                           "seconds": 1
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("key", "value")
            )
        ).isEqualTo(
            new Execution(
                Map.of("key", "value"),
                List.of(Duration.ofSeconds(1))
            )
        );
    }

    @Test
    void givenSetThenWait_thenOutputEqualsSetOutput(Workflows workflows)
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
                       "setValue": {
                         "set": {
                           "key": "fromSet"
                         }
                       }
                     },
                     {
                       "waitAWhile": {
                         "wait": {
                           "seconds": 1
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("key", "fromInput")
            )
        ).isEqualTo(
            new Execution(
                Map.of("key", "fromSet"),
                List.of(Duration.ofSeconds(1))
            )
        );
    }

    @Test
    void givenMultipleWaits_thenTimersAreStartedInOrder(Workflows workflows)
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
                         "wait": {
                           "minutes": 1
                         }
                       }
                     },
                     {
                       "second": {
                         "wait": "PT2S"
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(
            new Execution(
                Map.of(),
                List.of(Duration.ofMinutes(1), Duration.ofSeconds(2))
            )
        );
    }

    @Test
    void givenUnsupportedIsoDuration_thenWorkflowFaults(Workflows workflows) {
        assertThatThrownBy(() ->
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
                       "waitAWhile": {
                         "wait": "P1Y"
                       }
                     }
                   ]
                 }
                """
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                )
            );
    }

    @Test
    void givenExpressionEvaluatingToNonString_thenWorkflowFaults(
        Workflows workflows
    ) {
        assertThatThrownBy(() ->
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
                       "waitAWhile": {
                         "wait": "${ .delay }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("delay", 5)
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                )
            );
    }

    @Test
    void givenExpressionEvaluatingToNull_thenWorkflowFaults(
        Workflows workflows
    ) {
        assertThatThrownBy(() ->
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
                       "waitAWhile": {
                         "wait": "${ .missing }"
                       }
                     }
                   ]
                 }
                """
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                )
            );
    }

    @Test
    void givenExpressionEvaluatingToInvalidDuration_thenWorkflowFaults(
        Workflows workflows
    ) {
        assertThatThrownBy(() ->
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
                       "waitAWhile": {
                         "wait": "${ .delay }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("delay", "soon")
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                )
            );
    }

    @Test
    void givenInvalidExpressionSyntax_thenWorkflowFaults(Workflows workflows) {
        assertThatThrownBy(() ->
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
                       "waitAWhile": {
                         "wait": "${ .delay | }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("delay", "PT5S")
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/expression"
                )
            );
    }

    @Test
    void givenIfEvaluatingToTrue_thenTimerIsStarted(Workflows workflows)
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
                       "waitAWhile": {
                         "if": "${ .run }",
                         "wait": "PT1S"
                       }
                     }
                   ]
                 }
                """,
                Map.of("run", true)
            )
        ).isEqualTo(
            new Execution(Map.of("run", true), List.of(Duration.ofSeconds(1)))
        );
    }

    @Test
    void givenIfEvaluatingToFalse_thenNoTimerIsStarted(Workflows workflows)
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
                       "waitAWhile": {
                         "if": "${ .run }",
                         "wait": "PT1S"
                       }
                     }
                   ]
                 }
                """,
                Map.of("run", false)
            )
        ).isEqualTo(new Execution(Map.of("run", false), List.of()));
    }

    @Test
    void givenIfEvaluatingToFalse_thenDurationExpressionIsNotEvaluated(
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
                       "waitAWhile": {
                         "if": "${ .run }",
                         "wait": "${ .delay }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("run", false, "delay", 5)
            )
        ).isEqualTo(new Execution(Map.of("run", false, "delay", 5), List.of()));
    }

    @Test
    void givenSkippedWaitBetweenWaits_thenOnlyOtherTimersAreStarted(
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
                         "wait": "PT1S"
                       }
                     },
                     {
                       "second": {
                         "if": "${ .run }",
                         "wait": "PT2S"
                       }
                     },
                     {
                       "third": {
                         "wait": "PT3S"
                       }
                     }
                   ]
                 }
                """,
                Map.of("run", false)
            )
        ).isEqualTo(
            new Execution(
                Map.of("run", false),
                List.of(Duration.ofSeconds(1), Duration.ofSeconds(3))
            )
        );
    }

    @Test
    void givenInputFrom_thenDurationExpressionIsEvaluatedAgainstTransformedInput(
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
                       "waitAWhile": {
                         "input": {
                           "from": "${ .config }"
                         },
                         "wait": "${ .delay }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("config", Map.of("delay", "PT5S"))
            )
        ).isEqualTo(
            new Execution(
                Map.of("delay", "PT5S"),
                List.of(Duration.ofSeconds(5))
            )
        );
    }

    @Test
    void givenInputFrom_thenOutputEqualsTransformedInput(Workflows workflows)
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
                       "waitAWhile": {
                         "input": {
                           "from": "${ { key } }"
                         },
                         "wait": {
                           "seconds": 1
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("key", "value", "extra", true)
            )
        ).isEqualTo(
            new Execution(
                Map.of("key", "value"),
                List.of(Duration.ofSeconds(1))
            )
        );
    }

    @Test
    void givenSetThenWaitWithInputFrom_thenFromIsEvaluatedAgainstSetOutput(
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
                         "set": {
                           "wrapped": {
                             "key": "value"
                           }
                         }
                       }
                     },
                     {
                       "waitAWhile": {
                         "input": {
                           "from": "${ .wrapped }"
                         },
                         "wait": "PT1S"
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(
            new Execution(
                Map.of("key", "value"),
                List.of(Duration.ofSeconds(1))
            )
        );
    }

    @Test
    void givenIfEvaluatingToFalse_thenInputFromIsNotEvaluated(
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
                       "waitAWhile": {
                         "if": "${ .run }",
                         "input": {
                           "from": "${ .run.missing }"
                         },
                         "wait": "PT1S"
                       }
                     }
                   ]
                 }
                """,
                Map.of("run", false)
            )
        ).isEqualTo(new Execution(Map.of("run", false), List.of()));
    }

    @Test
    void givenTaskAfterWaitWithInputFrom_thenTaskInputArgumentEqualsWaitOutput(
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
                       "waitAWhile": {
                         "input": {
                           "from": "${ .order }"
                         },
                         "wait": "PT1S"
                       }
                     },
                     {
                       "setRaw": {
                         "set": {
                           "raw": "${ $task.input }"
                         }
                       }
                     }
                   ]
                 }
                """,
                Map.of("order", Map.of("id", "1"), "extra", true)
            )
        ).isEqualTo(
            new Execution(
                Map.of("raw", Map.of("id", "1")),
                List.of(Duration.ofSeconds(1))
            )
        );
    }
}
