package com.github.maximtereshchenko.jflow.specifications;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

import com.fasterxml.jackson.core.JsonPointer;
import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.semver4j.Semver;

@ExtendWith(JFlowExtension.class)
final class WaitTaskTests {

    @Test
    void givenExpressionDuration_thenTimerEqualsDuration(Workflows workflows) throws IOException {
        workflows.addDefinition(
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
            """
        );
        var execution = workflows.execution(
            "namespace",
            "workflow",
            Semver.create(1, 0, 0),
            Map.of("delay", "PT5S")
        );
        workflows.wait(Duration.ofSeconds(5));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("delay", "PT5S"), List.of(Duration.ofSeconds(5))));
    }

    @Test
    void givenExpressionEvaluatingToInvalidDuration_thenWorkflowFaults(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("delay", "soon")
            )
        )
            .completesExceptionallyWithin(Duration.ofSeconds(3))
            .withThrowableOfType(ExecutionException.class)
            .havingCause()
            .isInstanceOf(WorkflowFailedException.class)
            .havingCause()
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/waitAWhile"),
                    "Invalid duration",
                    "Could not parse ISO-8601 literal 'soon'"
                )
            );
    }

    @Test
    void givenExpressionEvaluatingToNonString_thenWorkflowFaults(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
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
            """
        );
        assertThat(
            workflows.execution("namespace", "workflow", Semver.create(1, 0, 0), Map.of("delay", 5))
        )
            .completesExceptionallyWithin(Duration.ofSeconds(3))
            .withThrowableOfType(ExecutionException.class)
            .havingCause()
            .isInstanceOf(WorkflowFailedException.class)
            .havingCause()
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/waitAWhile"),
                    "Invalid expression result",
                    """
                    Expression '${ .delay }' evaluated to non-string:
                    5\
                    """
                )
            );
    }

    @Test
    void givenExpressionEvaluatingToNull_thenWorkflowFaults(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
            .withThrowableOfType(ExecutionException.class)
            .havingCause()
            .isInstanceOf(WorkflowFailedException.class)
            .havingCause()
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/waitAWhile"),
                    "Invalid expression result",
                    """
                    Expression '${ .missing }' evaluated to non-string:
                    null\
                    """
                )
            );
    }

    @Test
    void givenInlineDuration_thenTimerEqualsDuration(Workflows workflows) throws IOException {
        workflows.addDefinition(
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
        );
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
        workflows.wait(Duration.ofDays(2));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(),
                    List.of(
                        Duration.ofDays(1).plusHours(2).plusMinutes(3).plusSeconds(4).plusMillis(5)
                    )
                )
            );
    }

    @Test
    void givenInvalidExpressionSyntax_thenWorkflowFaults(Workflows workflows) throws IOException {
        workflows.addDefinition(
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("delay", "PT5S")
            )
        )
            .completesExceptionallyWithin(Duration.ofSeconds(3))
            .withThrowableOfType(ExecutionException.class)
            .havingCause()
            .isInstanceOf(WorkflowFailedException.class)
            .havingCause()
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/expression"
                    ),
                    400,
                    JsonPointer.compile("/do/0/waitAWhile"),
                    "Invalid expression",
                    "Could not evaluate expression ' .delay | '"
                )
            );
    }

    @Test
    void givenIsoLiteralDuration_thenTimerEqualsDuration(Workflows workflows) throws IOException {
        workflows.addDefinition(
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
        );
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
        workflows.wait(Duration.ofHours(3));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(),
                    List.of(Duration.ofHours(2).plusMinutes(15).plusSeconds(30))
                )
            );
    }

    @Test
    void givenPartialInlineDuration_thenMissingFieldsAreZero(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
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
        );
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
        workflows.wait(Duration.ofSeconds(30));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of(Duration.ofSeconds(30))));
    }

    @Test
    void givenUnsupportedIsoDuration_thenWorkflowFaults(Workflows workflows) throws IOException {
        workflows.addDefinition(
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
            .withThrowableOfType(ExecutionException.class)
            .havingCause()
            .isInstanceOf(WorkflowFailedException.class)
            .havingCause()
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/waitAWhile"),
                    "Invalid duration",
                    "Could not parse ISO-8601 literal 'P1Y'"
                )
            );
    }

    @Test
    void givenWait_thenOutputEqualsInput(Workflows workflows) throws IOException {
        workflows.addDefinition(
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
            """
        );
        var execution = workflows.execution(
            "namespace",
            "workflow",
            Semver.create(1, 0, 0),
            Map.of("key", "value")
        );
        workflows.wait(Duration.ofSeconds(1));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", "value"), List.of(Duration.ofSeconds(1))));
    }

    @Test
    void givenZeroDuration_thenNoTimerIsStarted(Workflows workflows) throws IOException {
        workflows.addDefinition(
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
    }
}
