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
final class ForkTaskTests {

    @Test
    void givenBranches_thenEachBranchReceivesForkTaskInput(Workflows workflows)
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
                      "parallel": {
                        "fork": {
                          "branches": [
                            {
                              "upper": {
                                "set": "${ .value + \\"-1\\" }"
                              }
                            },
                            {
                              "lower": {
                                "set": "${ .value + \\"-2\\" }"
                              }
                            }
                          ]
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("value", "shared")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(List.of("shared-1", "shared-2"), List.of())
            );
    }

    @Test
    void givenBranchesExportingToContext_thenSiblingBranchesSeeIsolatedContext(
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
                  "parallel": {
                    "fork": {
                      "branches": [
                        {
                          "first": {
                            "do": [
                              {
                                "writeContext": {
                                  "set": {
                                    "fromFirst": true
                                  },
                                  "export": {
                                    "as": "${ $context + . }"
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
                        },
                        {
                          "second": {
                            "do": [
                              {
                                "delay": {
                                  "wait": {
                                    "seconds": 1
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
                        }
                      ]
                    }
                  }
                }
              ]
            }
            """,
            Map.of("initial", "value")
        );
        workflows.wait(Duration.ofSeconds(1));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of("initial", "value", "fromFirst", true),
                        Map.of("initial", "value")
                    ),
                    List.of(Duration.ofSeconds(1))
                )
            );
    }

    @Test
    void givenBranchesWithoutCompete_thenOutputIsArrayOfBranchOutputsInDeclarationOrder(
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
                      "parallel": {
                        "fork": {
                          "branches": [
                            {
                              "first": {
                                "set": {
                                  "branch": "first"
                                }
                              }
                            },
                            {
                              "second": {
                                "set": {
                                  "branch": "second"
                                }
                              }
                            },
                            {
                              "third": {
                                "set": {
                                  "branch": "third"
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
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of("branch", "first"),
                        Map.of("branch", "second"),
                        Map.of("branch", "third")
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenBranchFaulting_thenWorkflowFaultsWithBranchError(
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
                      "parallel": {
                        "fork": {
                          "branches": [
                            {
                              "healthy": {
                                "set": "ok"
                              }
                            },
                            {
                              "failing": {
                                "set": {
                                  "bad": "${ .missing | }"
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/expression"
                    ),
                    400,
                    JsonPointer.compile(
                        "/do/0/parallel/fork/branches/1/failing/set/bad"
                    ),
                    "Invalid expression",
                    "Could not evaluate expression ' .missing | '"
                )
            );
    }

    @Test
    void givenCompeteFalseAndSlowFirstBranch_thenDeclarationOrderIsPreserved(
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
                  "parallel": {
                    "fork": {
                      "compete": false,
                      "branches": [
                        {
                          "slowFirst": {
                            "do": [
                              {
                                "delay": {
                                  "wait": {
                                    "seconds": 5
                                  }
                                }
                              },
                              {
                                "result": {
                                  "set": "first"
                                }
                              }
                            ]
                          }
                        },
                        {
                          "fastSecond": {
                            "set": "second"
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
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    List.of("first", "second"),
                    List.of(Duration.ofSeconds(5))
                )
            );
    }

    @Test
    void givenCompeteTrue_thenOutputEqualsWinningBranchOutput(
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
                      "race": {
                        "fork": {
                          "compete": true,
                          "branches": [
                            {
                              "slowBranch": {
                                "do": [
                                  {
                                    "delay": {
                                      "wait": {
                                        "seconds": 10
                                      }
                                    }
                                  },
                                  {
                                    "result": {
                                      "set": {
                                        "winner": "slow"
                                      }
                                    }
                                  }
                                ]
                              }
                            },
                            {
                              "fastBranch": {
                                "set": {
                                  "winner": "fast"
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
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("winner", "fast"),
                    List.of(Duration.ofSeconds(10))
                )
            );
    }

    @Test
    void givenCompetingForkWithNestedEnd_thenTerminatesEntireWorkflow(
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
                      "race": {
                        "fork": {
                          "compete": true,
                          "branches": [
                            {
                              "fastEndBranch": {
                                "set": {
                                  "winner": "fastEndBranch"
                                },
                                "then": "end"
                              }
                            },
                            {
                              "slowBranch": {
                                "do": [
                                  {
                                    "delay": {
                                      "wait": {
                                        "seconds": 5
                                      }
                                    }
                                  },
                                  {
                                    "finishSlow": {
                                      "set": {
                                        "winner": "slowBranch"
                                      }
                                    }
                                  }
                                ]
                              }
                            }
                          ]
                        }
                      }
                    },
                    {
                      "afterFork": {
                        "set": {
                          "reachedAfterFork": true
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("winner", "fastEndBranch"),
                    List.of(Duration.ofSeconds(5))
                )
            );
    }

    @Test
    void givenCompetingForkWithNestedExit_thenExitingBranchWinsRaceAndContinuesParent(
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
                      "race": {
                        "fork": {
                          "compete": true,
                          "branches": [
                            {
                              "fastExitBranch": {
                                "do": [
                                  {
                                    "earlyStep": {
                                      "set": {
                                        "winner": "fastExitBranch"
                                      },
                                      "then": "exit"
                                    }
                                  },
                                  {
                                    "skippedStep": {
                                      "set": {
                                        "winner": "unreachable"
                                      }
                                    }
                                  }
                                ]
                              }
                            },
                            {
                              "slowBranch": {
                                "do": [
                                  {
                                    "delay": {
                                      "wait": {
                                        "seconds": 5
                                      }
                                    }
                                  },
                                  {
                                    "finishSlow": {
                                      "set": {
                                        "winner": "slowBranch"
                                      }
                                    }
                                  }
                                ]
                              }
                            }
                          ]
                        }
                      }
                    },
                    {
                      "afterFork": {
                        "set": {
                          "winningBranch": "${ .winner }",
                          "continuedParent": true
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "winningBranch",
                        "fastExitBranch",
                        "continuedParent",
                        true
                    ),
                    List.of(Duration.ofSeconds(5))
                )
            );
    }

    @Test
    void givenCompetingForkWithNestedTaskName_thenBranchJumpsLocallyAndWinsRace(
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
                      "race": {
                        "fork": {
                          "compete": true,
                          "branches": [
                            {
                              "jumpingBranch": {
                                "do": [
                                  {
                                    "start": {
                                      "set": {
                                        "step": "start"
                                      },
                                      "then": "finish"
                                    }
                                  },
                                  {
                                    "slowMiddle": {
                                      "wait": {
                                        "seconds": 5
                                      }
                                    }
                                  },
                                  {
                                    "finish": {
                                      "set": {
                                        "winner": "jumpingBranch",
                                        "from": "${ .step }"
                                      }
                                    }
                                  }
                                ]
                              }
                            },
                            {
                              "slowBranch": {
                                "do": [
                                  {
                                    "delay": {
                                      "wait": {
                                        "seconds": 5
                                      }
                                    }
                                  },
                                  {
                                    "finishSlow": {
                                      "set": {
                                        "winner": "slowBranch"
                                      }
                                    }
                                  }
                                ]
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
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("winner", "jumpingBranch", "from", "start"),
                    List.of(Duration.ofSeconds(5))
                )
            );
    }

    @Test
    void givenEmptyBranchesAndCompeteFalse_thenOutputEqualsInput(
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
                      "parallel": {
                        "fork": {
                          "compete": false,
                          "branches": []
                        }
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
    void givenEmptyBranchesAndCompeteTrue_thenOutputEqualsInput(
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
                      "parallel": {
                        "fork": {
                          "compete": true,
                          "branches": []
                        }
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
    void givenMultiStepDoBranch_thenBranchOutputEqualsLastSubtaskOutput(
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
                      "parallel": {
                        "fork": {
                          "branches": [
                            {
                              "pipeline": {
                                "do": [
                                  {
                                    "stepOne": {
                                      "set": {
                                        "steps": "${ .steps + [1] }"
                                      }
                                    }
                                  },
                                  {
                                    "stepTwo": {
                                      "set": {
                                        "steps": "${ .steps + [2] }"
                                      }
                                    }
                                  }
                                ]
                              }
                            },
                            {
                              "single": {
                                "set": {
                                  "steps": "${ .steps + [99] }"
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
                Map.of("steps", List.of(0))
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of("steps", List.of(0, 1, 2)),
                        Map.of("steps", List.of(0, 99))
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenNonCompetingForkWithNestedEnd_thenCollectsAllBranchesAndEndsBeforeAfterFork(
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
                  "parallel": {
                    "fork": {
                      "compete": false,
                      "branches": [
                        {
                          "fastEndBranch": {
                            "set": {
                              "endedBy": "fastEndBranch"
                            },
                            "then": "end"
                          }
                        },
                        {
                          "slowBranch": {
                            "do": [
                              {
                                "delay": {
                                  "wait": {
                                    "seconds": 5
                                  }
                                }
                              },
                              {
                                "finishSlow": {
                                  "set": {
                                    "endedBy": "slowBranch"
                                  }
                                }
                              }
                            ]
                          }
                        }
                      ]
                    }
                  }
                },
                {
                  "afterFork": {
                    "set": {
                      "reachedAfterFork": true
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.wait(Duration.ofSeconds(5));
        assertThat(execution)
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of("endedBy", "fastEndBranch"),
                        Map.of("endedBy", "slowBranch")
                    ),
                    List.of(Duration.ofSeconds(5))
                )
            );
    }

    @Test
    void givenNonCompetingForkWithNestedExit_thenExitsBranchAndCollectsAllBranchOutputs(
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
                      "parallel": {
                        "fork": {
                          "compete": false,
                          "branches": [
                            {
                              "branchOne": {
                                "do": [
                                  {
                                    "first": {
                                      "set": {
                                        "branch": 1,
                                        "step": "first"
                                      },
                                      "then": "exit"
                                    }
                                  },
                                  {
                                    "second": {
                                      "set": {
                                        "branch": 1,
                                        "step": "second"
                                      }
                                    }
                                  }
                                ]
                              }
                            },
                            {
                              "branchTwo": {
                                "set": {
                                  "branch": 2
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
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of("branch", 1, "step", "first"),
                        Map.of("branch", 2)
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenNonCompetingForkWithNestedTaskName_thenJumpsWithinBranchScope(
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
                      "parallel": {
                        "fork": {
                          "compete": false,
                          "branches": [
                            {
                              "branchOne": {
                                "do": [
                                  {
                                    "start": {
                                      "set": {
                                        "from": "start"
                                      },
                                      "then": "finish"
                                    }
                                  },
                                  {
                                    "middle": {
                                      "set": {
                                        "from": "middle"
                                      }
                                    }
                                  },
                                  {
                                    "finish": {
                                      "set": {
                                        "branch": 1,
                                        "jumpedFrom": "${ .from }"
                                      }
                                    }
                                  }
                                ]
                              }
                            },
                            {
                              "branchTwo": {
                                "set": {
                                  "branch": 2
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
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of("branch", 1, "jumpedFrom", "start"),
                        Map.of("branch", 2)
                    ),
                    List.of()
                )
            );
    }
}
