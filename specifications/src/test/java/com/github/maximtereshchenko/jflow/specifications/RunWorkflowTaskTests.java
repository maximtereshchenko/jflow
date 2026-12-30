package com.github.maximtereshchenko.jflow.specifications;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

import com.fasterxml.jackson.core.JsonPointer;
import io.serverlessworkflow.api.types.RunTaskConfiguration;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

@ExtendWith(JFlowExtension.class)
final class RunWorkflowTaskTests {

    @Test
    void givenRunWorkflowWithAwaitFalse_thenDoesNotWaitAndOutputsTransformedInput(
        Workflows workflows
    ) throws IOException {
        workflows.add(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "child-ns",
                "name": "slow-child",
                "version": "1.0.0"
              },
              "do": [
                {
                  "wait": {
                    "wait": {
                      "seconds": 5
                    }
                  }
                },
                {
                  "done": {
                    "set": {
                      "status": "completed"
                    }
                  }
                }
              ]
            }
            """
        );
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "parent-ns",
                    "name": "parent-workflow",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "fireAndForget": {
                        "input": {
                          "from": {
                            "triggered": true
                          }
                        },
                        "run": {
                          "await": false,
                          "workflow": {
                            "namespace": "child-ns",
                            "name": "slow-child",
                            "version": "1.0.0"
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
            .isEqualTo(new Execution(Map.of("triggered", true), List.of()));
    }

    @Test
    void givenRunWorkflowWithAwaitFalse_thenSubflowContinuesAfterParentCompletes(
        Workflows workflows
    ) throws IOException {
        workflows.add(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "child-ns",
                "name": "detached-child",
                "version": "1.0.0"
              },
              "do": [
                {
                  "wait": {
                    "wait": {
                      "seconds": 5
                    }
                  }
                },
                {
                  "announceCompletion": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/detached-child",
                          "type": "com.example.child.completed.v1",
                          "data": {
                            "status": "completed"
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
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "parent-ns",
                    "name": "parent-workflow",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "fireAndForget": {
                        "input": {
                          "from": {
                            "triggered": true
                          }
                        },
                        "run": {
                          "await": false,
                          "workflow": {
                            "namespace": "child-ns",
                            "name": "detached-child",
                            "version": "1.0.0"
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
            .extracting(Execution::output)
            .isEqualTo(Map.of("triggered", true));
        workflows.wait(Duration.ofSeconds(5));
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "namespace",
                    "name": "listener",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "awaitChildCompletion": {
                        "listen": {
                          "to": {
                            "one": {
                              "with": {
                                "type": "com.example.child.completed.v1"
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
            .isEqualTo(new Execution(List.of(Map.of("status", "completed")), List.of()));
    }

    @Test
    void givenRunWorkflowWithInput_thenExecutesSubflowAndReturnsItsOutput(Workflows workflows)
        throws IOException {
        workflows.add(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "child-ns",
                "name": "child-workflow",
                "version": "1.0.0"
              },
              "do": [
                {
                  "greet": {
                    "set": {
                      "greeting": "${ \\"Hello, \\" + .name }"
                    }
                  }
                }
              ]
            }
            """
        );
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "parent-ns",
                    "name": "parent-workflow",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "callChild": {
                        "run": {
                          "workflow": {
                            "namespace": "child-ns",
                            "name": "child-workflow",
                            "version": "1.0.0",
                            "input": {
                              "name": "${ .user }"
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("user", "Alice")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("greeting", "Hello, Alice"), List.of()));
    }

    @Test
    void givenRunWorkflowWithInputExpressions_thenEvaluatesThemOnTransformedTaskInput(
        Workflows workflows
    ) throws IOException {
        workflows.add(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "child-ns",
                "name": "echo-child",
                "version": "1.0.0"
              },
              "do": [
                {
                  "echo": {
                    "set": {
                      "received": "${ . }"
                    }
                  }
                }
              ]
            }
            """
        );
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "parent-ns",
                    "name": "parent-workflow",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "prepare": {
                        "set": {
                          "user": "${ .user }",
                          "tenant": "acme"
                        },
                        "export": {
                          "as": "${ { tenant: .tenant } }"
                        }
                      }
                    },
                    {
                      "callChild": {
                        "input": {
                          "from": {
                            "first": "${ .user }"
                          }
                        },
                        "run": {
                          "workflow": {
                            "namespace": "child-ns",
                            "name": "echo-child",
                            "version": "1.0.0",
                            "input": {
                              "fromDot": "${ .first }",
                              "fromInput": "${ $input.first }",
                              "fromRawTaskInput": "${ $task.input.user }",
                              "fromContext": "${ $context.tenant }",
                              "fromTaskName": "${ $task.name }",
                              "literal": "static"
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("user", "Alice")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "received",
                        Map.of(
                            "fromDot",
                            "Alice",
                            "fromInput",
                            "Alice",
                            "fromRawTaskInput",
                            "Alice",
                            "fromContext",
                            "acme",
                            "fromTaskName",
                            "callChild",
                            "literal",
                            "static"
                        )
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenRunWorkflowWithInvalidSubflowInputSchema_thenFaultsWithValidationError(
        Workflows workflows
    ) throws IOException {
        workflows.add(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "child-ns",
                "name": "strict-child",
                "version": "1.0.0"
              },
              "input": {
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
              },
              "do": []
            }
            """
        );
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "parent-ns",
                    "name": "parent-workflow",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "callChild": {
                        "run": {
                          "workflow": {
                            "namespace": "child-ns",
                            "name": "strict-child",
                            "version": "1.0.0",
                            "input": {
                              "count": "not-an-integer"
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
                    JsonPointer.compile("/do/0/callChild"),
                    "Invalid value",
                    """
                    Input is not compliant with schema:
                    {
                      "count" : "not-an-integer"
                    }
                    [/count: string found, integer expected]\
                    """
                )
            );
    }

    @Test
    void givenRunWorkflowWithLatestVersion_thenResolvesLatestRegisteredVersion(Workflows workflows)
        throws IOException {
        workflows.add(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "child-ns",
                "name": "versioned-child",
                "version": "1.0.0"
              },
              "do": [
                {
                  "v1": {
                    "set": {
                      "version": "1.0.0"
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.add(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "child-ns",
                "name": "versioned-child",
                "version": "2.0.0"
              },
              "do": [
                {
                  "v2": {
                    "set": {
                      "version": "2.0.0"
                    }
                  }
                }
              ]
            }
            """
        );
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "parent-ns",
                    "name": "parent-workflow",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "runLatest": {
                        "run": {
                          "workflow": {
                            "namespace": "child-ns",
                            "name": "versioned-child",
                            "version": "latest"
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
            .isEqualTo(new Execution(Map.of("version", "2.0.0"), List.of()));
    }

    @Test
    void givenRunWorkflowWithoutInput_thenPassesTransformedTaskInputToSubflow(Workflows workflows)
        throws IOException {
        workflows.add(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "child-ns",
                "name": "child-workflow",
                "version": "1.0.0"
              },
              "do": [
                {
                  "greet": {
                    "set": {
                      "greeting": "${ \\"Hello, \\" + .name }"
                    }
                  }
                }
              ]
            }
            """
        );
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "parent-ns",
                    "name": "parent-workflow",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "callChild": {
                        "input": {
                          "from": {
                            "name": "${ .user }"
                          }
                        },
                        "run": {
                          "workflow": {
                            "namespace": "child-ns",
                            "name": "child-workflow",
                            "version": "1.0.0"
                          }
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("user", "Bob")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("greeting", "Hello, Bob"), List.of()));
    }

    @Test
    void givenRunWorkflowWithRaisingSubflow_thenFaultsWithErrorReferencingParentAndSubflowTasks(
        Workflows workflows
    ) throws IOException {
        workflows.add(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "child-ns",
                "name": "failing-child",
                "version": "1.0.0"
              },
              "do": [
                {
                  "prepare": {
                    "set": {
                      "value": 1
                    }
                  }
                },
                {
                  "fail": {
                    "raise": {
                      "error": {
                        "type": "https://example.com/errors/child-failure",
                        "status": 422,
                        "title": "Child failed",
                        "detail": "Something went wrong in the child"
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
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "parent-ns",
                    "name": "parent-workflow",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "prepare": {
                        "set": {
                          "value": 1
                        }
                      }
                    },
                    {
                      "callChild": {
                        "run": {
                          "workflow": {
                            "namespace": "child-ns",
                            "name": "failing-child",
                            "version": "1.0.0"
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
                    URI.create("https://example.com/errors/child-failure"),
                    422,
                    JsonPointer.compile("/do/1/callChild/do/1/fail"),
                    "Child failed",
                    "Something went wrong in the child"
                )
            );
    }

    @ParameterizedTest
    @EnumSource(RunTaskConfiguration.ProcessReturnType.class)
    void givenRunWorkflowWithReturn_thenIgnoresReturnAndOutputsSubflowOutput(
        RunTaskConfiguration.ProcessReturnType processReturnType,
        Workflows workflows
    ) throws IOException {
        workflows.add(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "child-ns",
                "name": "child-workflow",
                "version": "1.0.0"
              },
              "do": [
                {
                  "greet": {
                    "set": {
                      "greeting": "${ \\"Hello, \\" + .name }"
                    }
                  }
                }
              ]
            }
            """
        );
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "parent-ns",
                    "name": "parent-workflow",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "callChild": {
                        "run": {
                          "return": "%s",
                          "workflow": {
                            "namespace": "child-ns",
                            "name": "child-workflow",
                            "version": "1.0.0",
                            "input": {
                              "name": "${ .user }"
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """.formatted(processReturnType),
                Map.of("user", "Alice")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("greeting", "Hello, Alice"), List.of()));
    }

    @Test
    void givenRunWorkflowWithUnregisteredLatestVersion_thenFaultsWithConfigurationError(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.execution(
                """
                {
                  "document": {
                    "dsl": "1.1.0",
                    "namespace": "parent-ns",
                    "name": "parent-workflow",
                    "version": "1.0.0"
                  },
                  "do": [
                    {
                      "callChild": {
                        "run": {
                          "workflow": {
                            "namespace": "child-ns",
                            "name": "missing-child",
                            "version": "latest"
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/configuration"
                    ),
                    400,
                    JsonPointer.compile("/do/0/callChild"),
                    "Workflow not found",
                    "No workflow definition is registered for 'child-ns:missing-child:latest'"
                )
            );
    }
}
