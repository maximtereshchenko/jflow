package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

import com.fasterxml.jackson.core.JsonPointer;
import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.URI;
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
                        "wait": "${ .delay }"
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
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/waitAWhile/wait"),
                    "Invalid duration",
                    "Could not parse ISO-8601 literal 'P1Y'"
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
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/waitAWhile/wait"),
                    "Invalid expression result",
                    """
                    Expression '${ .delay }' evaluated to non-string:
                    5\
                    """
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
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/waitAWhile/wait"),
                    "Invalid expression result",
                    """
                    Expression '${ .missing }' evaluated to non-string:
                    null\
                    """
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
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/waitAWhile/wait"),
                    "Invalid duration",
                    "Could not parse ISO-8601 literal 'soon'"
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
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/expression"
                    ),
                    400,
                    JsonPointer.compile("/do/0/waitAWhile/wait"),
                    "Invalid expression",
                    "Could not evaluate expression ' .delay | '"
                )
            );
    }
}
