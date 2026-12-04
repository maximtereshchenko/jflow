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
final class ForkTaskTests {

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
        ).isEqualTo(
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
    void givenCompeteFalseAndSlowFirstBranch_thenDeclarationOrderIsPreserved(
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
            )
        ).isEqualTo(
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
        ).isEqualTo(
            new Execution(
                Map.of("winner", "fast"),
                List.of(Duration.ofSeconds(10))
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
        ).isEqualTo(new Execution(Map.of("key", "value"), List.of()));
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
        ).isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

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
        ).isEqualTo(new Execution(List.of("shared-1", "shared-2"), List.of()));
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
        ).isEqualTo(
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
    void givenBranchesExportingToContext_thenSiblingBranchesSeeIsolatedContext(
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
            )
        ).isEqualTo(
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
    void givenBranchExpressions_thenExpressionsHaveArguments(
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
                                "input": {
                                  "from": {
                                    "transformed": "yes"
                                  }
                                },
                                "set": {
                                  "hasContext": "${ $context.key == \\"value\\" }",
                                  "hasInput": "${ $input.transformed == \\"yes\\" }",
                                  "hasWorkflowId": "${ $workflow.id | type == \\"string\\" }",
                                  "hasWorkflowDefinition": "${ $workflow.definition.document.name == \\"workflow\\" }",
                                  "hasWorkflowInput": "${ ($workflow.input.key == \\"value\\") and ($workflow.input.transformed == null) }",
                                  "hasWorkflowStartedAt": "${ ($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\") }",
                                  "hasTaskName": "${ $task.name == \\"first\\" }",
                                  "hasTaskReference": "${ $task.reference == \\"/do/0/parallel/fork/branches/0/first\\" }",
                                  "hasTaskDefinition": "${ ($task.definition | type == \\"object\\") and ($task.definition.set.hasTaskName == \\"${ $task.name == \\\\\\"first\\\\\\" }\\") }",
                                  "hasTaskInput": "${ ($task.input.key == \\"value\\") and ($task.input.transformed == null) }",
                                  "hasTaskStartedAt": "${ ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") }"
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
                Map.of("key", "value")
            )
        ).isEqualTo(
            new Execution(
                List.of(
                    Map.ofEntries(
                        Map.entry("hasContext", true),
                        Map.entry("hasInput", true),
                        Map.entry("hasWorkflowId", true),
                        Map.entry("hasWorkflowDefinition", true),
                        Map.entry("hasWorkflowInput", true),
                        Map.entry("hasWorkflowStartedAt", true),
                        Map.entry("hasTaskName", true),
                        Map.entry("hasTaskReference", true),
                        Map.entry("hasTaskDefinition", true),
                        Map.entry("hasTaskInput", true),
                        Map.entry("hasTaskStartedAt", true)
                    )
                ),
                List.of()
            )
        );
    }

    @Test
    void givenBranchFaulting_thenWorkflowFaultsWithBranchError(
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
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/expression"
                )
            );
    }

    @Test
    void givenNonCompetingForkWithNestedEnd_thenCollectsAllBranchesAndEndsBeforeAfterFork(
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
            )
        ).isEqualTo(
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
        ).isEqualTo(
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
        ).isEqualTo(
            new Execution(
                List.of(
                    Map.of("branch", 1, "jumpedFrom", "start"),
                    Map.of("branch", 2)
                ),
                List.of()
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
        ).isEqualTo(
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
        ).isEqualTo(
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
        ).isEqualTo(
            new Execution(
                Map.of("winner", "jumpingBranch", "from", "start"),
                List.of(Duration.ofSeconds(5))
            )
        );
    }
}
