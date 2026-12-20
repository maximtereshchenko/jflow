package com.github.maximtereshchenko.jflow.specifications;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

import com.fasterxml.jackson.core.JsonPointer;
import com.github.tomakehurst.wiremock.junit5.WireMockRuntimeInfo;
import com.github.tomakehurst.wiremock.junit5.WireMockTest;
import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class WorkflowTests {

    @Test
    void givenBackwardTaskNameDirective_thenLoopsUntilConditionStopsJump(Workflows workflows)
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
                      "init": {
                        "set": {
                          "count": 0
                        }
                      }
                    },
                    {
                      "increment": {
                        "set": {
                          "count": "${ .count + 1 }"
                        }
                      }
                    },
                    {
                      "checkDone": {
                        "if": "${ .count < 3 }",
                        "set": "${ . }",
                        "then": "increment"
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("count", 3), List.of()));
    }

    @Test
    void givenChainedTasks_thenTaskInputEqualsPreviousTaskOutput(Workflows workflows)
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
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("second", "other"), List.of()));
    }

    @Test
    void givenChildWorkflowExceedingTimeout_thenFaultsWithTimeoutError(Workflows workflows)
        throws IOException {
        var execution = workflows.execution(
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
                  "timedDo": {
                    "timeout": {
                      "after": {
                        "seconds": 1
                      }
                    },
                    "do": [
                      {
                        "slowWait": {
                          "wait": {
                            "seconds": 5
                          }
                        }
                      }
                    ]
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(1));
        assertThat(execution)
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
                    URI.create("https://open-workflow-specification.org/spec/1.0.0/errors/timeout"),
                    408,
                    JsonPointer.compile("/do/0/timedDo"),
                    "Operation timed out",
                    "Operation timed out after 'PT1S'"
                )
            );
    }

    @Test
    void givenEndDirective_thenWorkflowOutputTransformationStillApplies(Workflows workflows)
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
                      "earlyEnd": {
                        "set": {
                          "value": "early",
                          "ignored": true
                        },
                        "then": "end"
                      }
                    },
                    {
                      "unreachable": {
                        "set": {
                          "value": "late"
                        }
                      }
                    }
                  ],
                  "output": {
                    "as": "${ .value }"
                  }
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("early", List.of()));
    }

    @Test
    void givenEndDirectiveInNestedDoScope_thenTerminatesEntireWorkflow(Workflows workflows)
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
                      "nestedScope": {
                        "do": [
                          {
                            "innerFirst": {
                              "set": {
                                "source": "innerFirst"
                              },
                              "then": "end"
                            }
                          },
                          {
                            "innerSecond": {
                              "set": {
                                "source": "innerSecond"
                              }
                            }
                          }
                        ]
                      }
                    },
                    {
                      "outerSecond": {
                        "set": {
                          "source": "outerSecond"
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("source", "innerFirst"), List.of()));
    }

    @Test
    void givenEndDirectiveInRootScope_thenTerminatesWorkflowGracefullyAndSkipsRemainingTasks(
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
                          "completedAt": "first"
                        },
                        "then": "end"
                      }
                    },
                    {
                      "second": {
                        "set": {
                          "completedAt": "second"
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("completedAt", "first"), List.of()));
    }

    @Test
    void givenExitDirectiveInForLoop_thenExitsCurrentIterationAndContinuesLoop(Workflows workflows)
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
                      "init": {
                        "set": {
                          "processed": []
                        }
                      }
                    },
                    {
                      "iterate": {
                        "for": {
                          "each": "num",
                          "in": [1, 2, 3]
                        },
                        "do": [
                          {
                            "skipTwo": {
                              "if": "${ $num == 2 }",
                              "set": "${ . }",
                              "then": "exit"
                            }
                          },
                          {
                            "append": {
                              "set": {
                                "processed": "${ .processed + [$num] }"
                              }
                            }
                          }
                        ]
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("processed", List.of(1, 3)), List.of()));
    }

    @Test
    void givenExitDirectiveInNestedDoScope_thenExitsNestedScopeAndContinuesParentScope(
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
                      "nestedScope": {
                        "do": [
                          {
                            "innerFirst": {
                              "set": {
                                "fromInner": "innerFirst"
                              },
                              "then": "exit"
                            }
                          },
                          {
                            "innerSecond": {
                              "set": {
                                "fromInner": "innerSecond"
                              }
                            }
                          }
                        ]
                      }
                    },
                    {
                      "outerSecond": {
                        "set": {
                          "received": "${ .fromInner }",
                          "fromOuter": "outerSecond"
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of("received", "innerFirst", "fromOuter", "outerSecond"),
                    List.of()
                )
            );
    }

    @Test
    void givenExitDirectiveInRootScope_thenTerminatesWorkflowGracefully(Workflows workflows)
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
                          "status": "exited"
                        },
                        "then": "exit"
                      }
                    },
                    {
                      "second": {
                        "set": {
                          "status": "continued"
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("status", "exited"), List.of()));
    }

    @Test
    void givenExplicitContinueDirective_thenProceedsToNextTaskInDeclarationOrder(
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
                          "step": "first"
                        },
                        "then": "continue"
                      }
                    },
                    {
                      "second": {
                        "set": {
                          "step": "second"
                        },
                        "then": "continue"
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("step", "second"), List.of()));
    }

    @Test
    void givenExportAs_thenWorkflowOutputEqualsContext(Workflows workflows) throws IOException {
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
                        "export": {
                          "as": "${ .key }"
                        },
                        "set": {
                          "key": "value"
                        }
                      }
                    },
                    {
                      "outputContext": {
                        "set": "${ $context }"
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("value", List.of()));
    }

    @Test
    void givenExportSchema_thenInvalidExportedContextFailsWithValidationError(Workflows workflows)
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
                        "set": "ignored",
                        "export": {
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "count"
                              ],
                              "properties": {
                                "count": {
                                  "type": "integer"
                                }
                              }
                            }
                          }
                        }
                      }
                    },
                    {
                      "readContext": {
                        "set": "${ $context }"
                      }
                    }
                  ]
                }
                """,
                Map.of("count", "value")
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
                    JsonPointer.compile("/do/0/setValue"),
                    "Invalid value",
                    """
                    Context is not compliant with schema:
                    {
                      "count" : "value"
                    }
                    [/count: string found, integer expected]\
                    """
                )
            );
    }

    @Test
    void givenExportSchema_thenValidExportedContextPassesValidation(Workflows workflows)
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
                        "set": "ignored",
                        "export": {
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "count"
                              ],
                              "properties": {
                                "count": {
                                  "type": "integer"
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("count", 42)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("ignored", List.of()));
    }

    @Test
    void givenExportSchemaWithAs_thenValidationOccursAfterContextUpdate(Workflows workflows)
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
                        "set": "ignored",
                        "export": {
                          "as": {
                            "status": "exported"
                          },
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "status"
                              ],
                              "properties": {
                                "status": {
                                  "type": "string"
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("ignored", List.of()));
    }

    @Test
    void givenFlowDirectiveTargetingDifferentScopeDepth_thenFails(Workflows workflows)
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
                      "outerJump": {
                        "set": {
                          "step": "outer"
                        },
                        "then": "innerTask"
                      }
                    },
                    {
                      "nested": {
                        "do": [
                          {
                            "innerTask": {
                              "set": {
                                "step": "inner"
                              }
                            }
                          }
                        ]
                      }
                    }
                  ]
                }
                """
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/configuration"
                    ),
                    400,
                    JsonPointer.compile("/do/0/outerJump"),
                    "Invalid flow directive",
                    "Could not find task 'innerTask'"
                )
            );
    }

    @Test
    void givenFlowDirectiveTargetingNonExistentTask_thenFails(Workflows workflows)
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
                      "invalidJump": {
                        "set": {
                          "step": "start"
                        },
                        "then": "doesNotExist"
                      }
                    }
                  ]
                }
                """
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/configuration"
                    ),
                    400,
                    JsonPointer.compile("/do/0/invalidJump"),
                    "Invalid flow directive",
                    "Could not find task 'doesNotExist'"
                )
            );
    }

    @Test
    void givenIfAndInputFrom_thenIfIsEvaluatedAgainstRawInput(Workflows workflows)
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
                        "if": "${ .key }",
                        "input": {
                          "from": "${ .nested }"
                        },
                        "set": {
                          "key": "${ .key }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("key", true, "nested", Map.of("key", false))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", false), List.of()));
    }

    @Test
    void givenIfFalse_thenInputSchemaIsNotEvaluated(Workflows workflows) throws IOException {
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
                      "set": {
                        "if": "${ .run }",
                        "input": {
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "missing"
                              ],
                              "properties": {
                                "missing": {
                                  "type": "string"
                                }
                              }
                            }
                          }
                        },
                        "set": {
                          "ran": true
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("run", false)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("run", false), List.of()));
    }

    @Test
    void givenIfOnPreviousOutput_thenIfEvaluatedAgainstRawTaskInput(Workflows workflows)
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
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("run", false), List.of()));
    }

    @Test
    void givenInputFromOnPreviousOutput_thenFromEvaluatedAgainstRawTaskInput(Workflows workflows)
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
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "first"), List.of()));
    }

    @Test
    void givenInputSchema_thenInvalidInputFailsWithValidationError(Workflows workflows)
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
                        "input": {
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "name"
                              ],
                              "properties": {
                                "name": {
                                  "type": "string"
                                }
                              }
                            }
                          }
                        },
                        "set": {
                          "validated": true
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("name", 123)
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
                    JsonPointer.compile("/do/0/setValue"),
                    "Invalid value",
                    """
                    Input is not compliant with schema:
                    {
                      "name" : 123
                    }
                    [/name: integer found, string expected]\
                    """
                )
            );
    }

    @Test
    void givenInputSchema_thenValidInputPassesValidation(Workflows workflows) throws IOException {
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
                        "input": {
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "name"
                              ],
                              "properties": {
                                "name": {
                                  "type": "string"
                                }
                              }
                            }
                          }
                        },
                        "set": {
                          "validated": true
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("name", "test")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("validated", true), List.of()));
    }

    @Test
    void givenInputSchemaWithFrom_thenInvalidRawInputFails(Workflows workflows) throws IOException {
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
                        "input": {
                          "from": "${ .order }",
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "id"
                              ],
                              "properties": {
                                "id": {
                                  "type": "string"
                                }
                              }
                            }
                          }
                        },
                        "set": {
                          "validated": true
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("order", Map.of("id", "123"))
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
                    JsonPointer.compile("/do/0/setValue"),
                    "Invalid value",
                    """
                    Input is not compliant with schema:
                    {
                      "order" : {
                        "id" : "123"
                      }
                    }
                    [: required property 'id' not found]\
                    """
                )
            );
    }

    @Test
    void givenInputSchemaWithFrom_thenValidationOccursBeforeTransformation(Workflows workflows)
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
                        "input": {
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "id"
                              ],
                              "properties": {
                                "id": {
                                  "type": "string"
                                }
                              }
                            }
                          },
                          "from": {
                            "id": 1
                          }
                        },
                        "set": {
                          "id": "${ .id }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("id", "123")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("id", 1), List.of()));
    }

    @Test
    void givenMultipleTasksExceedingWorkflowTimeoutCumulatively_thenFaultsWithTimeoutError(
        Workflows workflows
    ) throws IOException {
        var execution = workflows.execution(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "timeout": {
                "after": {
                  "seconds": 2
                }
              },
              "do": [
                {
                  "firstWait": {
                    "wait": {
                      "seconds": 1
                    }
                  }
                },
                {
                  "secondWait": {
                    "wait": {
                      "seconds": 2
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(2));
        assertThat(execution)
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
                    URI.create("https://open-workflow-specification.org/spec/1.0.0/errors/timeout"),
                    408,
                    JsonPointer.compile(""),
                    "Operation timed out",
                    "Operation timed out after 'PT2S'"
                )
            );
    }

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
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenObjectExportAs_thenWorkflowOutputEqualsContext(Workflows workflows)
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
                        "export": {
                          "as": {
                            "result": "${ .key }"
                          }
                        },
                        "set": {
                          "key": "value"
                        }
                      }
                    },
                    {
                      "outputContext": {
                        "set": "${ $context }"
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "value"), List.of()));
    }

    @Test
    void givenObjectOutputAs_thenWorkflowOutputEqualsTransformedTaskOutput(Workflows workflows)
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
                        "output": {
                          "as": {
                            "result": "${ .key }"
                          }
                        },
                        "set": {
                          "key": "value",
                          "ignored": true
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "value"), List.of()));
    }

    @Test
    void givenObjectWorkflowOutputAs_thenWorkflowOutputEqualsTransformedLastTaskOutput(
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
                          "key": "value",
                          "ignored": true
                        }
                      }
                    }
                  ],
                  "output": {
                    "as": {
                      "result": "${ .key }"
                    }
                  }
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "value"), List.of()));
    }

    @Test
    void givenOutputAs_thenWorkflowOutputEqualsTransformedTaskOutput(Workflows workflows)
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
                        "output": {
                          "as": "${ .key }"
                        },
                        "set": {
                          "key": "value",
                          "ignored": true
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("value", List.of()));
    }

    @Test
    void givenOutputAsWithTaskOutput_thenAccessesRawTaskOutputViaTaskVariable(Workflows workflows)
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
                      "produce": {
                        "set": {
                          "value": "raw-value"
                        },
                        "output": {
                          "as": "${ { fromTaskOutput: $task.output.value } }"
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("fromTaskOutput", "raw-value"), List.of()));
    }

    @Test
    void givenOutputSchema_thenInvalidOutputFailsWithValidationError(Workflows workflows)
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
                        "set": "invalid",
                        "output": {
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "name"
                              ],
                              "properties": {
                                "name": {
                                  "type": "string"
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """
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
                    JsonPointer.compile("/do/0/setValue"),
                    "Invalid value",
                    """
                    Output is not compliant with schema:
                    "invalid"
                    [: string found, object expected]\
                    """
                )
            );
    }

    @Test
    void givenOutputSchema_thenValidOutputPassesValidation(Workflows workflows) throws IOException {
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
                          "name": "John"
                        },
                        "output": {
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "name"
                              ],
                              "properties": {
                                "name": {
                                  "type": "string"
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("name", "John"), List.of()));
    }

    @Test
    void givenOutputSchemaWithAs_thenInvalidTransformedOutputFails(Workflows workflows)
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
                        "output": {
                          "as": "${ .order }",
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "id"
                              ],
                              "properties": {
                                "id": {
                                  "type": "string"
                                }
                              }
                            }
                          }
                        },
                        "set": {
                          "order": "invalid"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("order", Map.of("id", "123"))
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
                    JsonPointer.compile("/do/0/setValue"),
                    "Invalid value",
                    """
                    Output is not compliant with schema:
                    "invalid"
                    [: string found, object expected]\
                    """
                )
            );
    }

    @Test
    void givenOutputSchemaWithAs_thenValidationOccursAfterTransformation(Workflows workflows)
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
                          "id": "${ .id }"
                        },
                        "output": {
                          "as": {
                            "id": "123"
                          },
                          "schema": {
                            "document": {
                              "type": "object",
                              "required": [
                                "id"
                              ],
                              "properties": {
                                "id": {
                                  "type": "string"
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("id", 123)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("id", "123"), List.of()));
    }

    @Test
    void givenSkippedTask_thenNextTaskInputEqualsSkippedTaskInput(Workflows workflows)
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
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "first"), List.of()));
    }

    @Test
    void givenSkippedTaskWithThenDirective_thenDirectiveIsIgnoredAndContinuesSequentially(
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
                      "skipped": {
                        "if": "${ false }",
                        "set": {
                          "ran": "skipped"
                        },
                        "then": "end"
                      }
                    },
                    {
                      "nextTask": {
                        "set": {
                          "ran": "nextTask"
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("ran", "nextTask"), List.of()));
    }

    @Test
    void givenTask_thenWorkflowOutputEqualsTaskOutput(Workflows workflows) throws IOException {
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
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenTaskExceedingTimeoutReferencedFromUse_thenFaultsWithTimeoutError(Workflows workflows)
        throws IOException {
        var execution = workflows.execution(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "timeouts": {
                  "shortTimeout": {
                    "after": {
                      "seconds": 1
                    }
                  }
                }
              },
              "do": [
                {
                  "slowWait": {
                    "timeout": "shortTimeout",
                    "wait": {
                      "seconds": 5
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(1));
        assertThat(execution)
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
                    URI.create("https://open-workflow-specification.org/spec/1.0.0/errors/timeout"),
                    408,
                    JsonPointer.compile("/do/0/slowWait"),
                    "Operation timed out",
                    "Operation timed out after 'PT1S'"
                )
            );
    }

    @Test
    void givenTaskNameDirective_thenJumpsToTargetTaskInSameScope(Workflows workflows)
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
                          "from": "first"
                        },
                        "then": "third"
                      }
                    },
                    {
                      "second": {
                        "set": {
                          "from": "second"
                        }
                      }
                    },
                    {
                      "third": {
                        "set": {
                          "receivedFrom": "${ .from }"
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("receivedFrom", "first"), List.of()));
    }

    @Test
    void givenTaskWithinTimeout_thenCompletesNormally(Workflows workflows) throws IOException {
        var execution = workflows.execution(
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
                  "quickWait": {
                    "timeout": {
                      "after": {
                        "seconds": 5
                      }
                    },
                    "wait": {
                      "seconds": 1
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(1));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(Map.of(), List.of(Duration.ofSeconds(5), Duration.ofSeconds(1)))
            );
    }

    @Test
    void givenWaitWorkflowActivityExceedingTimeout_thenFaultsWithTimeoutError(Workflows workflows)
        throws IOException {
        var execution = workflows.execution(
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
                  "slowWait": {
                    "timeout": {
                      "after": {
                        "seconds": 1
                      }
                    },
                    "wait": {
                      "seconds": 5
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(1));
        assertThat(execution)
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
                    URI.create("https://open-workflow-specification.org/spec/1.0.0/errors/timeout"),
                    408,
                    JsonPointer.compile("/do/0/slowWait"),
                    "Operation timed out",
                    "Operation timed out after 'PT1S'"
                )
            );
    }

    @Test
    void givenWorkflowCompletingWithinTimeout_thenCompletesNormally(Workflows workflows)
        throws IOException {
        var execution = workflows.execution(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "timeout": {
                "after": {
                  "seconds": 5
                }
              },
              "do": [
                {
                  "quickWait": {
                    "wait": {
                      "seconds": 1
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(1));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(Map.of(), List.of(Duration.ofSeconds(5), Duration.ofSeconds(1)))
            );
    }

    @Test
    void givenWorkflowExceedingTimeout_thenFaultsWithTimeoutError(Workflows workflows)
        throws IOException {
        var execution = workflows.execution(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "timeout": {
                "after": {
                  "seconds": 1
                }
              },
              "do": [
                {
                  "slowWait": {
                    "wait": {
                      "seconds": 5
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(1));
        assertThat(execution)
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
                    URI.create("https://open-workflow-specification.org/spec/1.0.0/errors/timeout"),
                    408,
                    JsonPointer.compile(""),
                    "Operation timed out",
                    "Operation timed out after 'PT1S'"
                )
            );
    }

    @Test
    void givenWorkflowExceedingTimeoutReferencedFromUse_thenFaultsWithTimeoutError(
        Workflows workflows
    ) throws IOException {
        var execution = workflows.execution(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "timeouts": {
                  "shortTimeout": {
                    "after": {
                      "seconds": 1
                    }
                  }
                }
              },
              "timeout": "shortTimeout",
              "do": [
                {
                  "slowWait": {
                    "wait": {
                      "seconds": 5
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(1));
        assertThat(execution)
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
                    URI.create("https://open-workflow-specification.org/spec/1.0.0/errors/timeout"),
                    408,
                    JsonPointer.compile(""),
                    "Operation timed out",
                    "Operation timed out after 'PT1S'"
                )
            );
    }

    @Test
    void givenWorkflowInputFrom_thenInitialContextEqualsTransformedWorkflowInput(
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
                  "input": {
                    "from": "${ .transformed }"
                  },
                  "do": [
                    {
                      "setContext": {
                        "set": {
                          "context": "${ $context }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("raw", "original", "transformed", Map.of("value", "updated"))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("context", Map.of("value", "updated")), List.of()));
    }

    @Test
    void givenWorkflowInputFrom_thenTransformedWorkflowInput(Workflows workflows)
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
                  "input": {
                    "from": "${ .nested }"
                  },
                  "do": [ ]
                }
                """,
                Map.of("nested", Map.of("key", "value"))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenWorkflowInputSchema_thenInvalidInputFailsWithValidationError(Workflows workflows)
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
                  "input": {
                    "schema": {
                      "document": {
                        "type": "object",
                        "required": [
                          "name"
                        ],
                        "properties": {
                          "name": {
                            "type": "string"
                          }
                        }
                      }
                    }
                  },
                  "do": [ ]
                }
                """,
                Map.of("name", 123)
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
                    JsonPointer.compile(""),
                    "Invalid value",
                    """
                    Input is not compliant with schema:
                    {
                      "name" : 123
                    }
                    [/name: integer found, string expected]\
                    """
                )
            );
    }

    @Test
    void givenWorkflowInputSchema_thenValidInputPassesValidation(Workflows workflows)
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
                  "input": {
                    "schema": {
                      "document": {
                        "type": "object",
                        "required": [
                          "name"
                        ],
                        "properties": {
                          "name": {
                            "type": "string"
                          }
                        }
                      }
                    }
                  },
                  "do": [ ]
                }
                """,
                Map.of("name", "test")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("name", "test"), List.of()));
    }

    @Test
    void givenWorkflowInputSchemaWithFrom_thenValidationOccursBeforeTransformation(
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
                  "input": {
                    "schema": {
                      "document": {
                        "type": "object",
                        "required": [
                          "id"
                        ],
                        "properties": {
                          "id": {
                            "type": "string"
                          }
                        }
                      }
                    },
                    "from": {
                      "id": 1
                    }
                  },
                  "do": [ ]
                }
                """,
                Map.of("id", "123")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("id", 1), List.of()));
    }

    @Test
    void givenWorkflowOutputAs_thenWorkflowOutputEqualsTransformedLastTaskOutput(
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
                          "key": "value",
                          "ignored": true
                        }
                      }
                    }
                  ],
                  "output": {
                    "as": "${ .key }"
                  }
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("value", List.of()));
    }

    @Test
    void givenWorkflowOutputAsAndNoTasks_thenTransformsWorkflowInput(Workflows workflows)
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
                  "do": [ ],
                  "output": {
                    "as": "${ .key }"
                  }
                }
                """,
                Map.of("key", "value", "ignored", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("value", List.of()));
    }

    @Test
    void givenWorkflowOutputAsWithContext_thenAccessesExportedContext(Workflows workflows)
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
                      "exportContext": {
                        "set": {
                          "fromTask": "taskValue"
                        },
                        "export": {
                          "as": {
                            "fromContext": "contextValue"
                          }
                        }
                      }
                    }
                  ],
                  "output": {
                    "as": {
                      "task": "${ .fromTask }",
                      "context": "${ $context.fromContext }"
                    }
                  }
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(Map.of("task", "taskValue", "context", "contextValue"), List.of())
            );
    }

    @Test
    void givenWorkflowOutputSchema_thenInvalidOutputFailsWithValidationError(Workflows workflows)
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
                        "set": "invalid"
                      }
                    }
                  ],
                  "output": {
                    "schema": {
                      "document": {
                        "type": "object",
                        "required": [
                          "name"
                        ],
                        "properties": {
                          "name": {
                            "type": "string"
                          }
                        }
                      }
                    }
                  }
                }
                """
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
                    JsonPointer.compile(""),
                    "Invalid value",
                    """
                    Output is not compliant with schema:
                    "invalid"
                    [: string found, object expected]\
                    """
                )
            );
    }

    @Test
    void givenWorkflowOutputSchema_thenValidOutputPassesValidation(Workflows workflows)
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
                          "name": "John"
                        }
                      }
                    }
                  ],
                  "output": {
                    "schema": {
                      "document": {
                        "type": "object",
                        "required": [
                          "name"
                        ],
                        "properties": {
                          "name": {
                            "type": "string"
                          }
                        }
                      }
                    }
                  }
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("name", "John"), List.of()));
    }

    @Test
    void givenWorkflowOutputSchemaWithAs_thenInvalidTransformedOutputFails(Workflows workflows)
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
                          "id": "123"
                        }
                      }
                    }
                  ],
                  "output": {
                    "as": {
                      "id": 123
                    },
                    "schema": {
                      "document": {
                        "type": "object",
                        "required": [
                          "id"
                        ],
                        "properties": {
                          "id": {
                            "type": "string"
                          }
                        }
                      }
                    }
                  }
                }
                """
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
                    JsonPointer.compile(""),
                    "Invalid value",
                    """
                    Output is not compliant with schema:
                    {
                      "id" : 123
                    }
                    [/id: integer found, string expected]\
                    """
                )
            );
    }

    @Test
    void givenWorkflowOutputSchemaWithAs_thenValidationOccursAfterTransformation(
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
                          "id": 123
                        }
                      }
                    }
                  ],
                  "output": {
                    "as": {
                      "id": "123"
                    },
                    "schema": {
                      "document": {
                        "type": "object",
                        "required": [
                          "id"
                        ],
                        "properties": {
                          "id": {
                            "type": "string"
                          }
                        }
                      }
                    }
                  }
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("id", "123"), List.of()));
    }

    @Nested
    @WireMockTest(extensionScanningEnabled = true)
    class ActivityTimeout {

        @Test
        void givenActivityExceedingTimeout_thenFaultsWithTimeoutError(
            Workflows workflows,
            WireMockRuntimeInfo wireMockRuntimeInfo
        ) throws IOException {
            var execution = workflows.execution(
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
                      "slowWait": {
                        "timeout": {
                          "after": {
                            "seconds": 1
                          }
                        },
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/wait"
                        }
                      }
                    }
                  ]
                }
                """.formatted(wireMockRuntimeInfo.getHttpBaseUrl())
            );
            workflows.wait(Duration.ofSeconds(1));
            assertThat(execution)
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
                            "https://open-workflow-specification.org/spec/1.0.0/errors/timeout"
                        ),
                        408,
                        JsonPointer.compile("/do/0/slowWait"),
                        "Operation timed out",
                        "Operation timed out after 'PT1S'"
                    )
                );
        }
    }
}
