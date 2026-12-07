package com.github.maximtereshchenko.jflow;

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

@ExtendWith(JFlowExtension.class)
final class SwitchTaskTests {

    @Test
    void givenCaseWithContinueDirective_thenProceedsToNextTaskInDeclarationOrder(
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
                      "route": {
                        "switch": [
                          {
                            "proceed": {
                              "when": "${ true }",
                              "then": "continue"
                            }
                          }
                        ]
                      }
                    },
                    {
                      "followingTask": {
                        "set": {
                          "reached": true
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("reached", true), List.of()));
    }

    @Test
    void givenCaseWithEndDirective_thenTerminatesWorkflowImmediately(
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
                      "route": {
                        "switch": [
                          {
                            "stop": {
                              "when": "${ .stop == true }",
                              "then": "end"
                            }
                          }
                        ]
                      }
                    },
                    {
                      "afterSwitch": {
                        "set": {
                          "reachedAfter": true
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("stop", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("stop", true), List.of()));
    }

    @Test
    void givenCaseWithExitDirectiveInsideDo_thenExitsScopeAndContinuesParent(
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
                      "composite": {
                        "do": [
                          {
                            "route": {
                              "switch": [
                                {
                                  "leaveScope": {
                                    "when": "${ .exitScope == true }",
                                    "then": "exit"
                                  }
                                }
                              ]
                            }
                          },
                          {
                            "skippedInsideComposite": {
                              "set": {
                                "insideComposite": true
                              }
                            }
                          }
                        ]
                      }
                    },
                    {
                      "afterComposite": {
                        "set": {
                          "continuedParent": true,
                          "exitScope": "${ .exitScope }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("exitScope", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("continuedParent", true, "exitScope", true),
                    List.of()
                )
            );
    }

    @Test
    void givenDefaultCaseDeclaredBeforeMatchingCase_thenMatchingCaseTakesPrecedence(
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
                      "route": {
                        "switch": [
                          {
                            "fallback": {
                              "then": "handleDefault"
                            }
                          },
                          {
                            "specific": {
                              "when": "${ .match == true }",
                              "then": "handleSpecific"
                            }
                          }
                        ]
                      }
                    },
                    {
                      "handleDefault": {
                        "set": {
                          "branch": "default"
                        },
                        "then": "end"
                      }
                    },
                    {
                      "handleSpecific": {
                        "set": {
                          "branch": "specific"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("match", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("branch", "specific"), List.of()));
    }

    @Test
    void givenMatchingCase_thenTransitionsToTargetTask(Workflows workflows)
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
                      "route": {
                        "switch": [
                          {
                            "first": {
                              "when": "${ .type == \\"a\\" }",
                              "then": "handleA"
                            }
                          },
                          {
                            "second": {
                              "when": "${ .type == \\"b\\" }",
                              "then": "handleB"
                            }
                          }
                        ]
                      }
                    },
                    {
                      "handleA": {
                        "set": {
                          "handled": "a"
                        },
                        "then": "end"
                      }
                    },
                    {
                      "handleB": {
                        "set": {
                          "handled": "b"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("type", "b")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("handled", "b"), List.of()));
    }

    @Test
    void givenMultipleMatchingCases_thenFirstMatchingCaseWins(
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
                      "route": {
                        "switch": [
                          {
                            "first": {
                              "when": "${ .score > 10 }",
                              "then": "firstTarget"
                            }
                          },
                          {
                            "second": {
                              "when": "${ .score > 5 }",
                              "then": "secondTarget"
                            }
                          }
                        ]
                      }
                    },
                    {
                      "firstTarget": {
                        "set": {
                          "selected": "first"
                        },
                        "then": "end"
                      }
                    },
                    {
                      "secondTarget": {
                        "set": {
                          "selected": "second"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("score", 20)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("selected", "first"), List.of()));
    }

    @Test
    void givenNoMatchingCaseAndNoDefault_thenContinuesToNextTaskInDeclarationOrder(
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
                      "route": {
                        "switch": [
                          {
                            "never": {
                              "when": "${ .flag == true }",
                              "then": "skipped"
                            }
                          }
                        ]
                      }
                    },
                    {
                      "nextTask": {
                        "set": {
                          "continued": true,
                          "original": "${ .flag }"
                        },
                        "then": "end"
                      }
                    },
                    {
                      "skipped": {
                        "set": {
                          "continued": false
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("flag", false)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("continued", true, "original", false),
                    List.of()
                )
            );
    }

    @Test
    void givenNoMatchingCaseAndNoDefaultAtEndOfWorkflow_thenOutputEqualsInput(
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
                      "route": {
                        "switch": [
                          {
                            "never": {
                              "when": "${ false }",
                              "then": "route"
                            }
                          }
                        ]
                      }
                    }
                  ]
                }
                """,
                Map.of("key", "value")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenNoMatchingConditionAndDefaultCase_thenDefaultCaseMatches(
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
                      "route": {
                        "switch": [
                          {
                            "known": {
                              "when": "${ .status == \\"active\\" }",
                              "then": "handleActive"
                            }
                          },
                          {
                            "fallback": {
                              "then": "handleDefault"
                            }
                          }
                        ]
                      }
                    },
                    {
                      "handleActive": {
                        "set": {
                          "branch": "active"
                        },
                        "then": "end"
                      }
                    },
                    {
                      "handleDefault": {
                        "set": {
                          "branch": "default"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("status", "unknown")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("branch", "default"), List.of()));
    }

    @Test
    void givenSwitchTask_thenInputIsPassedUnchangedToTargetTask(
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
                      "route": {
                        "switch": [
                          {
                            "go": {
                              "when": "${ .user == \\"alice\\" }",
                              "then": "greet"
                            }
                          }
                        ]
                      }
                    },
                    {
                      "greet": {
                        "set": {
                          "greeting": "${ \\"Hello, \\" + .user }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("user", "alice")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("greeting", "Hello, alice"), List.of())
            );
    }

    @Test
    void givenWhenEvaluatingToNonBoolean_thenWorkflowFaultsWithValidationError(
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
                      "route": {
                        "switch": [
                          {
                            "invalid": {
                              "when": "${ .condition }",
                              "then": "target"
                            }
                          }
                        ]
                      }
                    },
                    {
                      "target": {
                        "set": "ok"
                      }
                    }
                  ]
                }
                """,
                Map.of("condition", "true")
            )
        )
            .completesExceptionallyWithin(Duration.ofSeconds(10))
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
                    JsonPointer.compile("/do/0/route/switch/invalid/when"),
                    "Invalid expression result",
                    """
                    Expression '${ .condition }' evaluated to non-boolean:
                    "true"\
                    """
                )
            );
    }
}
