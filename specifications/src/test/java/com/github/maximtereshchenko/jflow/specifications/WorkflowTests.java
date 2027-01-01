package com.github.maximtereshchenko.jflow.specifications;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.semver4j.Semver;

@ExtendWith(JFlowExtension.class)
final class WorkflowTests {

    @Test
    void givenBackwardTaskNameDirective_thenLoopsUntilConditionStopsJump(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("count", 3), List.of()));
    }

    @Test
    void givenChainedTasks_thenTaskInputEqualsPreviousTaskOutput(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("second", "other"), List.of()));
    }

    @Test
    void givenChildWorkflowExceedingTimeout_thenFaultsWithTimeoutError(Workflows workflows)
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
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("early", List.of()));
    }

    @Test
    void givenEndDirectiveInNestedDoScope_thenTerminatesEntireWorkflow(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("source", "innerFirst"), List.of()));
    }

    @Test
    void givenEndDirectiveInRootScope_thenTerminatesWorkflowGracefullyAndSkipsRemainingTasks(
        Workflows workflows
    ) throws IOException {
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("completedAt", "first"), List.of()));
    }

    @Test
    void givenExitDirectiveInForLoop_thenExitsCurrentIterationAndContinuesLoop(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("processed", List.of(1, 3)), List.of()));
    }

    @Test
    void givenExitDirectiveInNestedDoScope_thenExitsNestedScopeAndContinuesParentScope(
        Workflows workflows
    ) throws IOException {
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("status", "exited"), List.of()));
    }

    @Test
    void givenExplicitContinueDirective_thenProceedsToNextTaskInDeclarationOrder(
        Workflows workflows
    ) throws IOException {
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("step", "second"), List.of()));
    }

    @Test
    void givenExportAs_thenWorkflowOutputEqualsContext(Workflows workflows) throws IOException {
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("value", List.of()));
    }

    @Test
    void givenExportSchema_thenInvalidExportedContextFailsWithValidationError(Workflows workflows)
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("count", 42)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("ignored", List.of()));
    }

    @Test
    void givenExportSchemaWithAs_thenValidationOccursAfterContextUpdate(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("ignored", List.of()));
    }

    @Test
    void givenExtensionAfterTasks_thenReceiveTransformedTaskOutputAndTheirOutputIsDiscarded(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "capture": {
                      "extend": "set",
                      "when": "${ $task.name == \\"target\\" }",
                      "after": [
                        {
                          "record": {
                            "set": "${ { afterInput: .input, afterOutput: .output, rawOutput: .task.output } }",
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        },
                        {
                          "discard": {
                            "set": {
                              "discarded": true
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "set": {
                      "value": "raw"
                    },
                    "output": {
                      "as": "${ { transformed: .value } }"
                    }
                  }
                },
                {
                  "inspect": {
                    "set": "${ { context: $context, output: . } }"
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
                Map.of("key", "value")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "context",
                        Map.of(
                            "key",
                            "value",
                            "afterInput",
                            Map.of("key", "value"),
                            "afterOutput",
                            Map.of("transformed", "raw"),
                            "rawOutput",
                            Map.of("value", "raw")
                        ),
                        "output",
                        Map.of("transformed", "raw")
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenExtensionAfterWithExitDirective_thenReplacedOutputFailingSchemaFaultsWithValidationError(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "override": {
                      "extend": "set",
                      "after": [
                        {
                          "replace": {
                            "set": {
                              "replaced": "yes"
                            },
                            "then": "exit"
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "set": {
                      "replaced": true
                    },
                    "output": {
                      "schema": {
                        "document": {
                          "type": "object",
                          "required": [
                            "replaced"
                          ],
                          "properties": {
                            "replaced": {
                              "type": "boolean"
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
                    JsonPointer.compile("/do/0/target"),
                    "Invalid value",
                    """
                    Output is not compliant with schema:
                    {
                      "replaced" : "yes"
                    }
                    [/replaced: string found, boolean expected]\
                    """
                )
            );
    }

    @Test
    void givenExtensionAfterWithExitDirective_thenReplacesTaskOutputBeforeValidationAndExport(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "override": {
                      "extend": "set",
                      "when": "${ $task.name == \\"target\\" }",
                      "after": [
                        {
                          "replace": {
                            "set": {
                              "replaced": true
                            },
                            "then": "exit"
                          }
                        },
                        {
                          "skipped": {
                            "set": {
                              "skipped": true
                            },
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "set": {
                      "value": "set"
                    },
                    "output": {
                      "as": "${ { transformed: .value } }",
                      "schema": {
                        "document": {
                          "type": "object",
                          "required": [
                            "replaced"
                          ],
                          "properties": {
                            "replaced": {
                              "type": "boolean"
                            }
                          }
                        }
                      }
                    },
                    "export": {
                      "as": "${ $context + { exported: . } }"
                    }
                  }
                },
                {
                  "inspect": {
                    "set": "${ { context: $context, output: . } }"
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "context",
                        Map.of("exported", Map.of("replaced", true)),
                        "output",
                        Map.of("replaced", true)
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenExtensionAppliedToAllTasks_thenTasksInsideExtensionAreNotExtended(Workflows workflows)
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
              "use": {
                "extensions": [
                  {
                    "counter": {
                      "extend": "all",
                      "before": [
                        {
                          "count": {
                            "set": "${ . }",
                            "export": {
                              "as": "${ $context + { count: (($context.count // 0) + 1) } }"
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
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
                      "second": "value"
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
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("count", 3), List.of()));
    }

    @Test
    void givenExtensionBeforeExportAs_thenExtendedTaskSeesUpdatedContext(Workflows workflows)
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
              "use": {
                "extensions": [
                  {
                    "provideToken": {
                      "extend": "set",
                      "before": [
                        {
                          "provide": {
                            "set": {
                              "token": "abc"
                            },
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "set": "${ { token: $context.token } }"
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("token", "abc"), List.of()));
    }

    @Test
    void givenExtensionBeforeTasks_thenReceiveTransformedTaskInputAndTheirOutputIsDiscarded(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "capture": {
                      "extend": "set",
                      "when": "${ $task.name == \\"target\\" }",
                      "before": [
                        {
                          "record": {
                            "set": "${ { beforeInput: .input, rawInput: .task.input } }",
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        },
                        {
                          "discard": {
                            "set": {
                              "injected": true
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "input": {
                      "from": "${ { value: .raw } }"
                    },
                    "set": "${ { echoed: . } }"
                  }
                },
                {
                  "inspect": {
                    "set": "${ { context: $context, output: . } }"
                  }
                }
              ]
            }
            """
        );
        assertThat(
            workflows.execution("namespace", "workflow", Semver.create(1, 0, 0), Map.of("raw", 1))
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "context",
                        Map.of(
                            "raw",
                            1,
                            "beforeInput",
                            Map.of("value", 1),
                            "rawInput",
                            Map.of("raw", 1)
                        ),
                        "output",
                        Map.of("echoed", Map.of("value", 1))
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenExtensionBeforeWithExitDirective_thenBypassesExtendedTaskRemainingBeforeTasksAndOwnAfterTasks(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "mockRaise": {
                      "extend": "raise",
                      "before": [
                        {
                          "mock": {
                            "set": {
                              "mocked": true
                            },
                            "then": "exit"
                          }
                        },
                        {
                          "skippedBefore": {
                            "set": {
                              "skippedBefore": true
                            },
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ],
                      "after": [
                        {
                          "skippedAfter": {
                            "set": {
                              "skippedAfter": true
                            },
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "raise": {
                      "error": {
                        "type": "https://example.com/errors/not-mocked",
                        "status": 500
                      }
                    },
                    "output": {
                      "as": "${ { wrapped: . } }"
                    }
                  }
                },
                {
                  "inspect": {
                    "set": "${ { context: $context, output: . } }"
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "context",
                        Map.of(),
                        "output",
                        Map.of("wrapped", Map.of("mocked", true))
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenExtensionOnSkippedTask_thenExtensionIsNotApplied(Workflows workflows)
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
              "use": {
                "extensions": [
                  {
                    "guard": {
                      "extend": "set",
                      "before": [
                        {
                          "reject": {
                            "raise": {
                              "error": {
                                "type": "https://example.com/errors/rejected",
                                "status": 403
                              }
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "if": "${ false }",
                    "set": {
                      "value": "set"
                    }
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
                Map.of("key", "value")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenExtensionTaskRaisingError_thenFaultsWithInstancePointingToExtensionTask(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "guard": {
                      "extend": "set",
                      "before": [
                        {
                          "reject": {
                            "raise": {
                              "error": {
                                "type": "https://example.com/errors/rejected",
                                "status": 403,
                                "title": "Rejected",
                                "detail": "Extension rejected task"
                              }
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "set": {
                      "value": "set"
                    }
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
                    URI.create("https://example.com/errors/rejected"),
                    403,
                    JsonPointer.compile("/do/0/target/guard/before/0/reject"),
                    "Rejected",
                    "Extension rejected task"
                )
            );
    }

    @Test
    void givenExtensionTasks_thenInputCarriesExtendedTaskDescriptorAndTaskVariableDescribesOwnTask(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "describe": {
                      "extend": "set",
                      "when": "${ $task.name == \\"target\\" }",
                      "before": [
                        {
                          "record": {
                            "set": "${ { name: .task.name, reference: .task.reference, definedValue: .task.definition.set.value, ownName: $task.name, ownReference: $task.reference } }",
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "set": {
                      "value": "set"
                    }
                  }
                },
                {
                  "inspect": {
                    "set": "${ $context }"
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "name",
                        "target",
                        "reference",
                        "/do/0/target",
                        "definedValue",
                        "set",
                        "ownName",
                        "record",
                        "ownReference",
                        "/do/0/target/describe/before/0/record"
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenExtensionWhen_thenEvaluatedAgainstTransformedTaskInput(Workflows workflows)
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
              "use": {
                "extensions": [
                  {
                    "marker": {
                      "extend": "set",
                      "when": "${ .input.apply == true }",
                      "before": [
                        {
                          "mark": {
                            "set": {
                              "applied": true
                            },
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "input": {
                      "from": "${ { apply: .flag } }"
                    },
                    "set": "${ . }",
                    "output": {
                      "as": "${ { context: $context, output: . } }"
                    }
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
                Map.of("flag", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "context",
                        Map.of("flag", true, "applied", true),
                        "output",
                        Map.of("apply", true)
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenExtensionWhenFalse_thenExtensionIsNotApplied(Workflows workflows) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "guard": {
                      "extend": "set",
                      "when": "${ $task.name == \\"other\\" }",
                      "before": [
                        {
                          "reject": {
                            "raise": {
                              "error": {
                                "type": "https://example.com/errors/rejected",
                                "status": 403
                              }
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "set": {
                      "value": "set"
                    }
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("value", "set"), List.of()));
    }

    @Test
    void givenFlowDirectiveTargetingDifferentScopeDepth_thenFails(Workflows workflows)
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("key", true, "nested", Map.of("key", false))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", false), List.of()));
    }

    @Test
    void givenIfFalse_thenInputSchemaIsNotEvaluated(Workflows workflows) throws IOException {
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("run", false)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("run", false), List.of()));
    }

    @Test
    void givenIfOnPreviousOutput_thenIfEvaluatedAgainstRawTaskInput(Workflows workflows)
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("run", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("run", false), List.of()));
    }

    @Test
    void givenInputFromOnPreviousOutput_thenFromEvaluatedAgainstRawTaskInput(Workflows workflows)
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("wrapped", Map.of("key", "input"))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "first"), List.of()));
    }

    @Test
    void givenInputSchema_thenInvalidInputFailsWithValidationError(Workflows workflows)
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("name", "test")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("validated", true), List.of()));
    }

    @Test
    void givenInputSchemaWithFrom_thenInvalidRawInputFails(Workflows workflows) throws IOException {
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("id", "123")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("id", 1), List.of()));
    }

    @Test
    void givenMissingSecretNotDeclaredInUseSecrets_thenEvaluatesToNull(Workflows workflows)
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
                  "readMissingSecret": {
                    "set": {
                      "value": "${ $secrets.missing }"
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addSecret("missing", "value");
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Collections.singletonMap("value", null), List.of()));
    }

    @Test
    void givenMultipleExtensions_thenBeforeTasksRunInDeclarationOrderAndAfterTasksInReverseOrder(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "first": {
                      "extend": "set",
                      "when": "${ $task.name == \\"target\\" }",
                      "before": [
                        {
                          "logBefore": {
                            "set": "${ . }",
                            "export": {
                              "as": "${ $context + { log: (($context.log // []) + [\\"first-before\\"]) } }"
                            }
                          }
                        }
                      ],
                      "after": [
                        {
                          "logAfter": {
                            "set": "${ . }",
                            "export": {
                              "as": "${ $context + { log: (($context.log // []) + [\\"first-after\\"]) } }"
                            }
                          }
                        }
                      ]
                    }
                  },
                  {
                    "second": {
                      "extend": "set",
                      "when": "${ $task.name == \\"target\\" }",
                      "before": [
                        {
                          "logBefore": {
                            "set": "${ . }",
                            "export": {
                              "as": "${ $context + { log: (($context.log // []) + [\\"second-before\\"]) } }"
                            }
                          }
                        }
                      ],
                      "after": [
                        {
                          "logAfter": {
                            "set": "${ . }",
                            "export": {
                              "as": "${ $context + { log: (($context.log // []) + [\\"second-after\\"]) } }"
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "set": {
                      "value": "set"
                    }
                  }
                },
                {
                  "inspect": {
                    "set": "${ $context.log }"
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of("first-before", "second-before", "second-after", "first-after"),
                    List.of()
                )
            );
    }

    @Test
    void givenMultipleExtensionsWithAfterExit_thenOuterAfterSeesReplacedOutput(Workflows workflows)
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
              "use": {
                "extensions": [
                  {
                    "outer": {
                      "extend": "set",
                      "when": "${ $task.name == \\"target\\" }",
                      "after": [
                        {
                          "record": {
                            "set": "${ { outerSaw: .output, outerSawRaw: .task.output } }",
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ]
                    }
                  },
                  {
                    "inner": {
                      "extend": "set",
                      "when": "${ $task.name == \\"target\\" }",
                      "after": [
                        {
                          "replace": {
                            "set": {
                              "replaced": true
                            },
                            "then": "exit"
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "set": {
                      "value": "set"
                    }
                  }
                },
                {
                  "inspect": {
                    "set": "${ { context: $context, output: . } }"
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "context",
                        Map.of(
                            "outerSaw",
                            Map.of("replaced", true),
                            "outerSawRaw",
                            Map.of("value", "set")
                        ),
                        "output",
                        Map.of("replaced", true)
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenMultipleExtensionsWithAfterExits_thenInnerAfterAlreadyRanAndOutermostReplacementWins(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "outer": {
                      "extend": "set",
                      "when": "${ $task.name == \\"target\\" }",
                      "after": [
                        {
                          "record": {
                            "set": "${ { outerSaw: .output } }",
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        },
                        {
                          "replace": {
                            "set": {
                              "by": "outer"
                            },
                            "then": "exit"
                          }
                        }
                      ]
                    }
                  },
                  {
                    "inner": {
                      "extend": "set",
                      "when": "${ $task.name == \\"target\\" }",
                      "after": [
                        {
                          "record": {
                            "set": {
                              "innerAfter": true
                            },
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        },
                        {
                          "replace": {
                            "set": {
                              "by": "inner"
                            },
                            "then": "exit"
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "set": {
                      "value": "set"
                    }
                  }
                },
                {
                  "inspect": {
                    "set": "${ { context: $context, output: . } }"
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "context",
                        Map.of("innerAfter", true, "outerSaw", Map.of("by", "inner")),
                        "output",
                        Map.of("by", "outer")
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenMultipleExtensionsWithBeforeExit_thenInnerExtensionsAreSkippedAndOuterAfterSeesMockedOutput(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "extensions": [
                  {
                    "outer": {
                      "extend": "raise",
                      "before": [
                        {
                          "record": {
                            "set": {
                              "outerBefore": true
                            },
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ],
                      "after": [
                        {
                          "record": {
                            "set": "${ { outerSaw: .output, outerSawRaw: .task.output } }",
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ]
                    }
                  },
                  {
                    "middle": {
                      "extend": "raise",
                      "before": [
                        {
                          "mock": {
                            "set": {
                              "mocked": true
                            },
                            "then": "exit"
                          }
                        }
                      ],
                      "after": [
                        {
                          "record": {
                            "set": {
                              "middleAfter": true
                            },
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ]
                    }
                  },
                  {
                    "inner": {
                      "extend": "raise",
                      "before": [
                        {
                          "record": {
                            "set": {
                              "innerBefore": true
                            },
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ],
                      "after": [
                        {
                          "record": {
                            "set": {
                              "innerAfter": true
                            },
                            "export": {
                              "as": "${ $context + . }"
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
              },
              "do": [
                {
                  "target": {
                    "raise": {
                      "error": {
                        "type": "https://example.com/errors/not-mocked",
                        "status": 500
                      }
                    },
                    "output": {
                      "as": "${ { wrapped: . } }"
                    }
                  }
                },
                {
                  "inspect": {
                    "set": "${ { context: $context, output: . } }"
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "context",
                        Map.of(
                            "outerBefore",
                            true,
                            "outerSaw",
                            Map.of("wrapped", Map.of("mocked", true)),
                            "outerSawRaw",
                            Map.of("mocked", true)
                        ),
                        "output",
                        Map.of("wrapped", Map.of("mocked", true))
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenMultipleTasksExceedingWorkflowTimeoutCumulatively_thenFaultsWithTimeoutError(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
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
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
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
        workflows.addDefinition(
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("key", "value")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenObjectExportAs_thenWorkflowOutputEqualsContext(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "value"), List.of()));
    }

    @Test
    void givenObjectOutputAs_thenWorkflowOutputEqualsTransformedTaskOutput(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "value"), List.of()));
    }

    @Test
    void givenObjectSecret_thenNestedPropertiesAccessibleViaSecretExpression(Workflows workflows)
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
              "use": {
                "secrets": [
                  "database"
                ]
              },
              "do": [
                {
                  "readObjectSecret": {
                    "set": {
                      "host": "${ $secrets.database.host }",
                      "username": "${ $secrets.database.credentials.username }",
                      "password": "${ $secrets.database.credentials.password }"
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addSecret(
            "database",
            """
            {
              "host": "db.internal",
              "credentials": {
                "username": "admin",
                "password": "s3cr3t"
              }
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of("host", "db.internal", "username", "admin", "password", "s3cr3t"),
                    List.of()
                )
            );
    }

    @Test
    void givenObjectSecret_whenReferencedDirectly_thenReturnsWholeObject(Workflows workflows)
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
              "use": {
                "secrets": [
                  "connection"
                ]
              },
              "do": [
                {
                  "readWholeObject": {
                    "set": "${ $secrets.connection }"
                  }
                }
              ]
            }
            """
        );
        workflows.addSecret(
            "connection",
            """
            {
              "host": "localhost",
              "port": 5432
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("host", "localhost", "port", 5432), List.of()));
    }

    @Test
    void givenObjectWorkflowOutputAs_thenWorkflowOutputEqualsTransformedLastTaskOutput(
        Workflows workflows
    ) throws IOException {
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "value"), List.of()));
    }

    @Test
    void givenOutputAs_thenWorkflowOutputEqualsTransformedTaskOutput(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("value", List.of()));
    }

    @Test
    void givenOutputAsWithTaskOutput_thenAccessesRawTaskOutputViaTaskVariable(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("fromTaskOutput", "raw-value"), List.of()));
    }

    @Test
    void givenOutputSchema_thenInvalidOutputFailsWithValidationError(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("name", "John"), List.of()));
    }

    @Test
    void givenOutputSchemaWithAs_thenInvalidTransformedOutputFails(Workflows workflows)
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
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
            """
        );
        assertThat(
            workflows.execution("namespace", "workflow", Semver.create(1, 0, 0), Map.of("id", 123))
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("id", "123"), List.of()));
    }

    @Test
    void givenScalarStringSecret_thenAccessibleViaSecretExpression(Workflows workflows)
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
              "use": {
                "secrets": [
                  "apiKey"
                ]
              },
              "do": [
                {
                  "readSecret": {
                    "set": {
                      "value": "${ $secrets.apiKey }"
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addSecret("apiKey", "secret-api-key");
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("value", "secret-api-key"), List.of()));
    }

    @Test
    void givenSecretDeclaredInUseSecretsDoesNotExist_thenFaultsWithAuthorizationError(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "secrets": [
                  "nonExistentSecret"
                ]
              },
              "do": [
                {
                  "readSecret": {
                    "set": {
                      "value": "${ $secrets.nonExistentSecret }"
                    }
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/authorization"
                    ),
                    403,
                    JsonPointer.empty(),
                    "Secret is not found",
                    "Secret 'nonExistentSecret' is declared but does not exist"
                )
            );
    }

    @Test
    void givenSecretUsedInIfAndExportAndOutputExpressions_thenEvaluatesCorrectly(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "secrets": [
                  "featureFlag",
                  "prefix"
                ]
              },
              "do": [
                {
                  "conditional": {
                    "if": "${ $secrets.featureFlag }",
                    "set": {
                      "raw": "${ $secrets.prefix + \\"-ok\\" }"
                    },
                    "export": {
                      "as": {
                        "exportedPrefix": "${ $secrets.prefix }"
                      }
                    }
                  }
                }
              ],
              "output": {
                "as": {
                  "result": "${ .raw }",
                  "fromContext": "${ $context.exportedPrefix }"
                }
              }
            }
            """
        );
        workflows.addSecret("featureFlag", "true");
        workflows.addSecret("prefix", "app");
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "app-ok", "fromContext", "app"), List.of()));
    }

    @Test
    void givenSkippedTask_thenNextTaskInputEqualsSkippedTaskInput(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("result", "first"), List.of()));
    }

    @Test
    void givenSkippedTaskWithThenDirective_thenDirectiveIsIgnoredAndContinuesSequentially(
        Workflows workflows
    ) throws IOException {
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("ran", "nextTask"), List.of()));
    }

    @Test
    void givenTask_thenWorkflowOutputEqualsTaskOutput(Workflows workflows) throws IOException {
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
                  "setTask": {
                    "set": {
                      "key": "value"
                    }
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
                Map.of("inputKey", "inputValue")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenTaskExceedingTimeoutReferencedFromUse_thenFaultsWithTimeoutError(Workflows workflows)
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
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("receivedFrom", "first"), List.of()));
    }

    @Test
    void givenTaskWithinTimeout_thenCompletesNormally(Workflows workflows) throws IOException {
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
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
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
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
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
        workflows.addDefinition(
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
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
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
        workflows.addDefinition(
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
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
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
        workflows.addDefinition(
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
        var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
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
        workflows.addDefinition(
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("raw", "original", "transformed", Map.of("value", "updated"))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("context", Map.of("value", "updated")), List.of()));
    }

    @Test
    void givenWorkflowInputFrom_thenTransformedWorkflowInput(Workflows workflows)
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
              "input": {
                "from": "${ .nested }"
              },
              "do": [ ]
            }
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("nested", Map.of("key", "value"))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenWorkflowInputSchema_thenInvalidInputFailsWithValidationError(Workflows workflows)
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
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
        workflows.addDefinition(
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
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
        workflows.addDefinition(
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
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("value", List.of()));
    }

    @Test
    void givenWorkflowOutputAsAndNoTasks_thenTransformsWorkflowInput(Workflows workflows)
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
              "do": [ ],
              "output": {
                "as": "${ .key }"
              }
            }
            """
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("key", "value", "ignored", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("value", List.of()));
    }

    @Test
    void givenWorkflowOutputAsWithContext_thenAccessesExportedContext(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(Map.of("task", "taskValue", "context", "contextValue"), List.of())
            );
    }

    @Test
    void givenWorkflowOutputSchema_thenInvalidOutputFailsWithValidationError(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("name", "John"), List.of()));
    }

    @Test
    void givenWorkflowOutputSchemaWithAs_thenInvalidTransformedOutputFails(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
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
            stubFor(get("/wait").willReturn(aResponse().withFixedDelay(2000)));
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
            var execution = workflows.execution("namespace", "workflow", Semver.create(1, 0, 0));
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
