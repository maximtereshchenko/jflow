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

@ExtendWith(JFlowExtension.class)
final class TryTaskTests {

    @Test
    void givenCatchDoTasks_thenExecutesRecoveryAndContinues(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://example.com/errors/failure",
                                  "status": 500,
                                  "detail": "Something went wrong"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "do": [
                            {
                              "recoverStep": {
                                "set": {
                                  "recovered": true,
                                  "caughtMessage": "${ $error.detail }",
                                  "caughtStatus": "${ $error.status }"
                                }
                              }
                            }
                          ]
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
                    Map.of(
                        "recovered",
                        true,
                        "caughtMessage",
                        "Something went wrong",
                        "caughtStatus",
                        500
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenCatchNotMatchedByFilter_thenDoesNotRetryAndWorkflowFaults(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://open-workflow-specification.org/spec/1.0.0/errors/authentication",
                                  "status": 401,
                                  "instance": "/failStep"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "errors": {
                            "with": {
                              "status": 503
                            }
                          },
                          "retry": {
                            "when": "${ true }",
                            "delay": {
                              "seconds": 2
                            },
                            "backoff": {
                              "constant": {}
                            },
                            "limit": {
                              "attempt": {
                                "count": 3
                              }
                            }
                          },
                          "do": [
                            {
                              "shouldNotRun": {
                                "set": {
                                  "reached": true
                                }
                              }
                            }
                          ]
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/authentication"
                    ),
                    401,
                    JsonPointer.compile("/failStep"),
                    null,
                    null
                )
            );
    }

    @Test
    void givenCatchThenDirective_thenOverridesNormalFlow(Workflows workflows) throws IOException {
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://example.com/errors/failure",
                                  "status": 500
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "do": [
                            {
                              "setErrorFallback": {
                                "set": {
                                  "path": "catch"
                                }
                              }
                            }
                          ],
                          "then": "finalStep"
                        }
                      }
                    },
                    {
                      "skippedStep": {
                        "set": {
                          "path": "normal"
                        }
                      }
                    },
                    {
                      "finalStep": {
                        "set": {
                          "completed": true,
                          "fromPath": "${ .path }"
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("completed", true, "fromPath", "catch"), List.of()));
    }

    @Test
    void givenCatchWhenAndExceptWhenExpressions_thenExpressionsHaveArgumentsAndError(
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
                      "seedContext": {
                        "set": {
                          "seed": "init"
                        },
                        "export": {
                          "as": "${ . }"
                        }
                      }
                    },
                    {
                      "tryTask": {
                        "input": {
                          "from": {
                            "seed": "init",
                            "tag": "task-in"
                          }
                        },
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://example.com/errors/boom",
                                  "status": 502,
                                  "title": "Bad Gateway",
                                  "detail": "Upstream failed"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "when": "${ ($context.seed == \\"init\\") and ($input.tag == \\"task-in\\") and ($workflow.id | type == \\"string\\") and ($workflow.definition.document.name == \\"workflow\\") and ($workflow.input.seed == \\"init\\") and ($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\") and ($task.name == \\"tryTask\\") and ($task.reference == \\"/do/1/tryTask\\") and ($task.definition | type == \\"object\\") and ($task.input.seed == \\"init\\") and ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") and ($error.type == \\"https://example.com/errors/boom\\") and ($error.status == 502) and ($error.title == \\"Bad Gateway\\") and ($error.detail == \\"Upstream failed\\") }",
                          "exceptWhen": "${ ($context.seed == \\"init\\") and ($input.tag == \\"task-in\\") and ($workflow.id | type == \\"string\\") and ($workflow.definition.document.name == \\"workflow\\") and ($workflow.input.seed == \\"init\\") and ($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\") and ($task.name == \\"tryTask\\") and ($task.reference == \\"/do/1/tryTask\\") and ($task.definition | type == \\"object\\") and ($task.input.seed == \\"init\\") and ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") and ($error.type == \\"https://example.com/errors/boom\\") and ($error.status == 502) and ($error.title == \\"Bad Gateway\\") and ($error.detail == \\"Upstream failed\\") | not }",
                          "do": [
                            {
                              "recordChecks": {
                                "set": {
                                  "whenPassed": "${ ($context.seed == \\"init\\") and ($input.tag == \\"task-in\\") and ($workflow.id | type == \\"string\\") and ($workflow.definition.document.name == \\"workflow\\") and ($workflow.input.seed == \\"init\\") and ($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\") and ($task.name == \\"recordChecks\\") and ($task.reference == \\"/do/1/tryTask/catch/do/0/recordChecks\\") and ($task.definition | type == \\"object\\") and ($task.input.seed == \\"init\\") and ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") and ($error.type == \\"https://example.com/errors/boom\\") and ($error.status == 502) and ($error.title == \\"Bad Gateway\\") and ($error.detail == \\"Upstream failed\\") }"
                                }
                              }
                            }
                          ]
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("seed", "init")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("whenPassed", true), List.of()));
    }

    @Test
    void givenCatchWithCustomAsVariable_thenSavesErrorUnderCustomName(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://example.com/errors/custom",
                                  "status": 422,
                                  "title": "Unprocessable"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "as": "customErr",
                          "do": [
                            {
                              "extractError": {
                                "set": {
                                  "title": "${ $customErr.title }"
                                }
                              }
                            }
                          ]
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("title", "Unprocessable"), List.of()));
    }

    @Test
    void givenCatchWithExceptWhenEvaluatingToTrue_thenErrorIsNotCaught(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://example.com/errors/fatal",
                                  "status": 500,
                                  "instance": "/failStep"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "exceptWhen": "${ $error.status == 500 }",
                          "do": [
                            {
                              "recover": {
                                "set": {
                                  "recovered": true
                                }
                              }
                            }
                          ]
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
                    URI.create("https://example.com/errors/fatal"),
                    500,
                    JsonPointer.compile("/failStep"),
                    null,
                    null
                )
            );
    }

    @Test
    void givenCatchWithoutDo_thenSwallowsErrorAndContinuesWithInput(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://example.com/errors/ignored",
                                  "status": 400
                                }
                              }
                            }
                          }
                        ],
                        "catch": {}
                      }
                    }
                  ]
                }
                """,
                Map.of("initial", "data")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("initial", "data"), List.of()));
    }

    @Test
    void givenCatchWithWhenEvaluatingToFalse_thenErrorIsNotCaught(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://example.com/errors/validation",
                                  "status": 400,
                                  "instance": "/failStep"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "when": "${ $error.status == 503 }",
                          "do": [
                            {
                              "recover": {
                                "set": {
                                  "recovered": true
                                }
                              }
                            }
                          ]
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
                    URI.create("https://example.com/errors/validation"),
                    400,
                    JsonPointer.compile("/failStep"),
                    null,
                    null
                )
            );
    }

    @Test
    void givenConstantBackoffAndAttemptCountLimit_thenRetriesExactCountAndRunsCatchDo(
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
              "do": [
                {
                  "tryTask": {
                    "try": [
                      {
                        "alwaysFails": {
                          "raise": {
                            "error": {
                              "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                              "status": 503
                            }
                          }
                        }
                      }
                    ],
                    "catch": {
                      "errors": {
                        "with": {
                          "status": 503
                        }
                      },
                      "retry": {
                        "delay": {
                          "seconds": 2
                        },
                        "backoff": {
                          "constant": {}
                        },
                        "limit": {
                          "attempt": {
                            "count": 3
                          }
                        }
                      },
                      "do": [
                        {
                          "afterExhaustion": {
                            "set": {
                              "exhausted": true
                            }
                          }
                        }
                      ]
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(4));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of("exhausted", true),
                    List.of(Duration.ofSeconds(2), Duration.ofSeconds(2))
                )
            );
    }

    @Test
    void givenExponentialBackoff_thenCalculatesDelayUsingPowersOfTwo(Workflows workflows)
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
                  "tryTask": {
                    "try": [
                      {
                        "alwaysFails": {
                          "raise": {
                            "error": {
                              "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                              "status": 503
                            }
                          }
                        }
                      }
                    ],
                    "catch": {
                      "retry": {
                        "delay": {
                          "seconds": 1
                        },
                        "backoff": {
                          "exponential": {}
                        },
                        "limit": {
                          "attempt": {
                            "count": 4
                          }
                        }
                      },
                      "do": [
                        {
                          "done": {
                            "set": {
                              "backoff": "exponential"
                            }
                          }
                        }
                      ]
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(7));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of("backoff", "exponential"),
                    List.of(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(4))
                )
            );
    }

    @Test
    void givenJitterRange_thenAppliesDelayWithinJitterBounds(Workflows workflows)
        throws IOException {
        var executionFuture = workflows.execution(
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
                  "tryTask": {
                    "try": [
                      {
                        "failStep": {
                          "raise": {
                            "error": {
                              "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                              "status": 503
                            }
                          }
                        }
                      }
                    ],
                    "catch": {
                      "retry": {
                        "delay": {
                          "seconds": 2
                        },
                        "backoff": {
                          "constant": {}
                        },
                        "jitter": {
                          "from": {
                            "seconds": 1
                          },
                          "to": {
                            "seconds": 3
                          }
                        },
                        "limit": {
                          "attempt": {
                            "count": 3
                          }
                        }
                      },
                      "do": [
                        {
                          "done": {
                            "set": {
                              "jitterApplied": true
                            }
                          }
                        }
                      ]
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(10));
        assertThat(executionFuture)
            .succeedsWithin(Duration.ofSeconds(3))
            .satisfies(
                execution ->
                    assertThat(execution.output()).isEqualTo(Map.of("jitterApplied", true)),
                execution ->
                    assertThat(execution.timers())
                        .hasSize(2)
                        .allSatisfy(duration ->
                            assertThat(duration).isGreaterThanOrEqualTo(Duration.ofSeconds(3))
                        )
                        .allSatisfy(duration ->
                            assertThat(duration).isLessThan(Duration.ofSeconds(5))
                        )
            );
    }

    @Test
    void givenJitterToLessThanFrom_thenWorkflowFaultsWithConfigurationError(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                                  "status": 503
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "retry": {
                            "delay": {
                              "seconds": 2
                            },
                            "backoff": {
                              "constant": {}
                            },
                            "jitter": {
                              "from": {
                                "seconds": 3
                              },
                              "to": {
                                "seconds": 1
                              }
                            },
                            "limit": {
                              "attempt": {
                                "count": 3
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/configuration"
                    ),
                    400,
                    JsonPointer.compile("/do/0/tryTask"),
                    "Invalid jitter interval",
                    "Jitter from duration 'PT3S' is greater than to duration 'PT1S'"
                )
            );
    }

    @Test
    void givenLimitAttemptDuration_thenFailsOnAttemptTimeLimit(Workflows workflows)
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
                  "tryTask": {
                    "try": [
                      {
                        "failStep": {
                          "raise": {
                            "error": {
                              "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                              "status": 503,
                              "instance": "/failStep"
                            }
                          }
                        }
                      }
                    ],
                    "catch": {
                      "retry": {
                        "delay": {
                          "seconds": 2
                        },
                        "backoff": {
                          "exponential": {}
                        },
                        "limit": {
                          "attempt": {
                            "count": 3,
                            "duration": {
                              "seconds": 3
                            }
                          }
                        }
                      },
                      "do": [
                        {
                          "done": {
                            "set": {
                              "limited": true,
                              "errorType": "${ $error.type }",
                              "errorStatus": "${ $error.status }"
                            }
                          }
                        }
                      ]
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(5));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "limited",
                        true,
                        "errorType",
                        "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                        "errorStatus",
                        503
                    ),
                    List.of(Duration.ofSeconds(2), Duration.ofSeconds(3))
                )
            );
    }

    @Test
    void givenLimitTotalDuration_thenFailsOnTotalLimit(Workflows workflows) throws IOException {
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
                  "tryTask": {
                    "try": [
                      {
                        "failStep": {
                          "raise": {
                            "error": {
                              "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                              "status": 503,
                              "instance": "/failStep"
                            }
                          }
                        }
                      }
                    ],
                    "catch": {
                      "retry": {
                        "delay": {
                          "seconds": 2
                        },
                        "backoff": {
                          "exponential": {}
                        },
                        "limit": {
                          "attempt": {
                            "count": 5
                          },
                          "duration": {
                            "seconds": 20
                          }
                        }
                      },
                      "do": [
                        {
                          "done": {
                            "set": {
                              "limited": true,
                              "errorType": "${ $error.type }",
                              "errorStatus": "${ $error.status }"
                            }
                          }
                        }
                      ]
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(30));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "limited",
                        true,
                        "errorType",
                        "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                        "errorStatus",
                        503
                    ),
                    List.of(
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(4),
                        Duration.ofSeconds(8),
                        Duration.ofSeconds(16)
                    )
                )
            );
    }

    @Test
    void givenLinearBackoff_thenCalculatesDelayUsingZeroBasedAttemptIndex(Workflows workflows)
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
                  "tryTask": {
                    "try": [
                      {
                        "alwaysFails": {
                          "raise": {
                            "error": {
                              "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                              "status": 503
                            }
                          }
                        }
                      }
                    ],
                    "catch": {
                      "retry": {
                        "delay": {
                          "seconds": 2
                        },
                        "backoff": {
                          "linear": {}
                        },
                        "limit": {
                          "attempt": {
                            "count": 4
                          }
                        }
                      },
                      "do": [
                        {
                          "done": {
                            "set": {
                              "backoff": "linear"
                            }
                          }
                        }
                      ]
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(12));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of("backoff", "linear"),
                    List.of(Duration.ofSeconds(2), Duration.ofSeconds(4), Duration.ofSeconds(6))
                )
            );
    }

    @Test
    void givenMatchingStaticErrorFilter_thenCatchesError(Workflows workflows) throws IOException {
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://example.com/errors/full-match",
                                  "status": 422,
                                  "instance": "/tryTask/try/0/failStep",
                                  "title": "Exact Title",
                                  "detail": "Exact Detail"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "errors": {
                            "with": {
                              "type": "https://example.com/errors/full-match",
                              "status": 422,
                              "instance": "/tryTask/try/0/failStep",
                              "title": "Exact Title",
                              "detail": "Exact Detail"
                            }
                          },
                          "do": [
                            {
                              "handleMatched": {
                                "set": {
                                  "matchedAll": true
                                }
                              }
                            }
                          ]
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("matchedAll", true), List.of()));
    }

    @Test
    void givenNonMatchingStaticErrorFilter_thenWorkflowFaults(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://open-workflow-specification.org/spec/1.0.0/errors/validation",
                                  "status": 400,
                                  "instance": "/failStep"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "errors": {
                            "with": {
                              "status": 503
                            }
                          },
                          "do": [
                            {
                              "fallback": {
                                "set": {
                                  "status": "fallback"
                                }
                              }
                            }
                          ]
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
                    JsonPointer.compile("/failStep"),
                    null,
                    null
                )
            );
    }

    @Test
    void givenRetryExceptWhenEvaluatingToTrue_thenSkipsRetryAndRunsCatchDo(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://example.com/errors/rate-limit",
                                  "status": 429,
                                  "title": "Too Many Requests"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "retry": {
                            "when": "${ $error.status >= 400 }",
                            "exceptWhen": "${ $error.status == 429 }",
                            "delay": {
                              "seconds": 3
                            },
                            "backoff": {
                              "constant": {}
                            },
                            "limit": {
                              "attempt": {
                                "count": 3
                              }
                            }
                          },
                          "do": [
                            {
                              "handleRateLimit": {
                                "set": {
                                  "skippedRetry": true,
                                  "status": "${ $error.status }"
                                }
                              }
                            }
                          ]
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("skippedRetry", true, "status", 429), List.of()));
    }

    @Test
    void givenRetryExhaustedWithoutCatchDo_thenWorkflowFaultsWithOriginalError(Workflows workflows)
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
                  "tryTask": {
                    "try": [
                      {
                        "failStep": {
                          "raise": {
                            "error": {
                              "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                              "status": 503,
                              "instance": "/failStep"
                            }
                          }
                        }
                      }
                    ],
                    "catch": {
                      "retry": {
                        "delay": {
                          "seconds": 1
                        },
                        "backoff": {
                          "constant": {}
                        },
                        "limit": {
                          "attempt": {
                            "count": 2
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
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/communication"
                    ),
                    503,
                    JsonPointer.compile("/failStep"),
                    null,
                    null
                )
            );
    }

    @Test
    void givenRetryWhenEvaluatingToFalse_thenDoesNotRetryAndRunsCatchDo(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://example.com/errors/no-retry",
                                  "status": 500,
                                  "detail": "Do not retry"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "retry": {
                            "when": "${ $error.status == 503 }",
                            "delay": {
                              "seconds": 5
                            },
                            "backoff": {
                              "constant": {}
                            },
                            "limit": {
                              "attempt": {
                                "count": 3
                              }
                            }
                          },
                          "do": [
                            {
                              "fallback": {
                                "set": {
                                  "retried": false,
                                  "reason": "${ $error.detail }"
                                }
                              }
                            }
                          ]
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
                new Execution(Map.of("retried", false, "reason", "Do not retry"), List.of())
            );
    }

    @Test
    void givenReusableRetryPolicyInUseBlock_thenAppliesPolicyTimersAndSucceeds(Workflows workflows)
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
                "retries": {
                  "referencedPolicy": {
                    "delay": {
                      "seconds": 2
                    },
                    "backoff": {
                      "exponential": {}
                    },
                    "limit": {
                      "attempt": {
                        "count": 3,
                        "duration": {
                          "seconds": 3
                        }
                      }
                    }
                  }
                }
              },
              "do": [
                {
                  "tryTask": {
                    "try": [
                      {
                        "failStep": {
                          "raise": {
                            "error": {
                              "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                              "status": 503,
                              "instance": "/failStep"
                            }
                          }
                        }
                      }
                    ],
                    "catch": {
                      "retry": "referencedPolicy",
                      "do": [
                        {
                          "done": {
                            "set": {
                              "recovered": true
                            }
                          }
                        }
                      ]
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(5));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of("recovered", true),
                    List.of(Duration.ofSeconds(2), Duration.ofSeconds(3))
                )
            );
    }

    @Test
    void givenStaticFilterWhenExceptWhenAndThen_thenEvaluatesAllAndFollowsFlowDirective(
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
                      "tryTask": {
                        "input": {
                          "from": {
                            "allowCatch": true,
                            "skipCatch": false,
                            "branch": "catch"
                          }
                        },
                        "try": [
                          {
                            "failStep": {
                              "raise": {
                                "error": {
                                  "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                                  "status": 503,
                                  "title": "Service Unavailable"
                                }
                              }
                            }
                          }
                        ],
                        "catch": {
                          "errors": {
                            "with": {
                              "type": "https://open-workflow-specification.org/spec/1.0.0/errors/communication",
                              "status": 503
                            }
                          },
                          "when": "${ ($error.status == 503) and ($input.allowCatch == true) }",
                          "exceptWhen": "${ $input.skipCatch == true }",
                          "do": [
                            {
                              "recover": {
                                "set": {
                                  "caughtWithAllConditions": true,
                                  "branch": "${ .branch }"
                                }
                              }
                            }
                          ],
                          "then": "afterCatch"
                        }
                      }
                    },
                    {
                      "skippedStep": {
                        "set": {
                          "caughtWithAllConditions": false,
                          "branch": "normal"
                        }
                      }
                    },
                    {
                      "afterCatch": {
                        "set": {
                          "caughtWithAllConditions": "${ .caughtWithAllConditions }",
                          "branch": "${ .branch }",
                          "reachedAfterCatch": true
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
                    Map.of(
                        "caughtWithAllConditions",
                        true,
                        "branch",
                        "catch",
                        "reachedAfterCatch",
                        true
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenSucceedingTryTasks_thenOutputsLastTaskResultAndSkipsCatch(Workflows workflows)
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
                      "tryTask": {
                        "try": [
                          {
                            "stepOne": {
                              "set": {
                                "step": 1
                              }
                            }
                          },
                          {
                            "stepTwo": {
                              "set": {
                                "step": 2,
                                "previous": "${ .step }"
                              }
                            }
                          }
                        ],
                        "catch": {
                          "do": [
                            {
                              "fallback": {
                                "set": {
                                  "step": "caught"
                                }
                              }
                            }
                          ]
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("step", 2, "previous", 1), List.of()));
    }
}
