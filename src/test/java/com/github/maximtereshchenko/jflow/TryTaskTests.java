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
import org.junit.jupiter.api.Disabled;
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
        ).isEqualTo(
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
    void givenCatchThenDirective_thenOverridesNormalFlow(Workflows workflows)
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
        ).isEqualTo(
            new Execution(
                Map.of("completed", true, "fromPath", "catch"),
                List.of()
            )
        );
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
        ).isEqualTo(new Execution(Map.of("whenPassed", true), List.of()));
    }

    @Test
    void givenCatchWithCustomAsVariable_thenSavesErrorUnderCustomName(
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
        ).isEqualTo(new Execution(Map.of("title", "Unprocessable"), List.of()));
    }

    @Test
    void givenCatchWithExceptWhenEvaluatingToTrue_thenErrorIsNotCaught(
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
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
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
    void givenCatchWithoutDo_thenSwallowsErrorAndContinuesWithInput(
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
        ).isEqualTo(new Execution(Map.of("initial", "data"), List.of()));
    }

    @Test
    void givenCatchWithWhenEvaluatingToFalse_thenErrorIsNotCaught(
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
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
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
    void givenMatchingStaticErrorFilter_thenCatchesError(Workflows workflows)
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
        ).isEqualTo(new Execution(Map.of("matchedAll", true), List.of()));
    }

    @Test
    void givenNonMatchingStaticErrorFilter_thenWorkflowFaults(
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
                    JsonPointer.compile("/failStep"),
                    null,
                    null
                )
            );
    }

    @Test
    @Disabled
    void givenRetryExhausted_thenExecutesCatchDoOrFaults(Workflows workflows)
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
                                "count": 2
                              }
                            }
                          },
                          "do": [
                            {
                              "afterRetriesFailed": {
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
            )
        ).isEqualTo(
            new Execution(
                Map.of("exhausted", true),
                List.of(Duration.ofSeconds(2), Duration.ofSeconds(2))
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
        ).isEqualTo(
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
    void givenSucceedingTryTasks_thenOutputsLastTaskResultAndSkipsCatch(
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
        ).isEqualTo(new Execution(Map.of("step", 2, "previous", 1), List.of()));
    }
}
