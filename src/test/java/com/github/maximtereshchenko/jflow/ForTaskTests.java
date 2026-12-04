package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class ForTaskTests {

    @Test
    void givenInlineArray_thenSubtasksRunForEachItem(Workflows workflows)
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
                      "loop": {
                        "for": {
                          "in": [
                            1,
                            2,
                            3
                          ]
                        },
                        "do": [
                          {
                            "append": {
                              "set": {
                                "steps": "${ .steps + [$item] }"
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
        ).isEqualTo(
            new Execution(Map.of("steps", List.of(1, 2, 3)), List.of())
        );
    }

    @Test
    void givenInExpression_thenCollectionIsEvaluatedAgainstTaskInput(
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
                      "loop": {
                        "for": {
                          "in": "${ .items }"
                        },
                        "do": [
                          {
                            "append": {
                              "set": {
                                "steps": "${ .steps + [$item] }"
                              }
                            }
                          }
                        ]
                      }
                    }
                  ]
                }
                """,
                Map.of("items", List.of("a", "b"))
            )
        ).isEqualTo(
            new Execution(Map.of("steps", List.of("a", "b")), List.of())
        );
    }

    @Test
    void givenTaskBeforeForTask_thenInExpressionEvaluatedAgainstPreviousOutput(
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
                      "prepare": {
                        "set": {
                          "items": [
                            1,
                            2
                          ]
                        }
                      }
                    },
                    {
                      "loop": {
                        "for": {
                          "in": "${ .items }"
                        },
                        "do": [
                          {
                            "append": {
                              "set": {
                                "steps": "${ .steps + [$item] }"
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
        ).isEqualTo(new Execution(Map.of("steps", List.of(1, 2)), List.of()));
    }

    @Test
    void givenNoAtProperty_thenIndexVariableIsZeroBasedIndex(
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
                      "loop": {
                        "for": {
                          "in": [
                            "a",
                            "b",
                            "c"
                          ]
                        },
                        "do": [
                          {
                            "append": {
                              "set": {
                                "steps": "${ .steps + [$index] }"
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
        ).isEqualTo(
            new Execution(Map.of("steps", List.of(0, 1, 2)), List.of())
        );
    }

    @Test
    void givenEachAndAtProperties_thenVariablesHaveCustomNames(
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
                      "loop": {
                        "for": {
                          "each": "pet",
                          "in": [
                            "cat",
                            "dog"
                          ],
                          "at": "position"
                        },
                        "do": [
                          {
                            "append": {
                              "set": {
                                "steps": "${ .steps + [{ \\"pet\\": $pet, \\"position\\": $position }] }"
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
        ).isEqualTo(
            new Execution(
                Map.of(
                    "steps",
                    List.of(
                        Map.of("pet", "cat", "position", 0),
                        Map.of("pet", "dog", "position", 1)
                    )
                ),
                List.of()
            )
        );
    }

    @Test
    void givenObjectItems_thenItemFieldsAreAccessible(Workflows workflows)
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
                      "loop": {
                        "for": {
                          "in": [
                            {
                              "id": 1
                            },
                            {
                              "id": 2
                            }
                          ]
                        },
                        "do": [
                          {
                            "append": {
                              "set": {
                                "steps": "${ .steps + [$item.id] }"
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
        ).isEqualTo(new Execution(Map.of("steps", List.of(1, 2)), List.of()));
    }

    @Test
    void givenMultipleSubtasks_thenAllSubtasksRunPerIterationInOrder(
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
                      "loop": {
                        "for": {
                          "in": [
                            "a",
                            "b"
                          ]
                        },
                        "do": [
                          {
                            "first": {
                              "set": {
                                "steps": "${ .steps + [$item + \\"1\\"] }"
                              }
                            }
                          },
                          {
                            "second": {
                              "set": {
                                "steps": "${ .steps + [$item + \\"2\\"] }"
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
        ).isEqualTo(
            new Execution(
                Map.of("steps", List.of("a1", "a2", "b1", "b2")),
                List.of()
            )
        );
    }

    @Test
    void givenEmptyCollection_thenOutputEqualsInput(Workflows workflows)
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
                      "loop": {
                        "for": {
                          "in": [
                        ]
                      },
                      "do": [
                        {
                          "replace": {
                            "set": {
                              "done": true
                            }
                          }
                        }
                      ]
                    }
                  }
                ]
                }
                """,
                Map.of("steps", List.of(1))
            )
        ).isEqualTo(new Execution(Map.of("steps", List.of(1)), List.of()));
    }

    @Test
    void givenSubtaskReplacingInput_thenOutputEqualsLastIterationOutput(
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
                      "loop": {
                        "for": {
                          "in": [
                            1,
                            2,
                            3
                          ]
                        },
                        "do": [
                          {
                            "replace": {
                              "set": {
                                "last": "${ $item }"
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
        ).isEqualTo(new Execution(Map.of("last", 3), List.of()));
    }

    @Test
    void givenWhileOnData_thenIterationStopsWhenConditionIsFalse(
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
                      "loop": {
                        "for": {
                          "in": [
                            1,
                            2,
                            3,
                            4
                          ]
                        },
                        "while": "${ (.steps | length) < 2 }",
                        "do": [
                          {
                            "append": {
                              "set": {
                                "steps": "${ .steps + [$item] }"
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
        ).isEqualTo(new Execution(Map.of("steps", List.of(1, 2)), List.of()));
    }

    @Test
    void givenWhileOnItem_thenConditionIsCheckedBeforeIteration(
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
                      "loop": {
                        "for": {
                          "in": [
                            1,
                            2,
                            3,
                            4
                          ]
                        },
                        "while": "${ $item < 3 }",
                        "do": [
                          {
                            "append": {
                              "set": {
                                "steps": "${ .steps + [$item] }"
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
        ).isEqualTo(new Execution(Map.of("steps", List.of(1, 2)), List.of()));
    }

    @Test
    void givenWhileInitiallyFalse_thenOutputEqualsInput(Workflows workflows)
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
                      "loop": {
                        "for": {
                          "in": [
                            1,
                            2
                          ]
                        },
                        "while": "${ .run }",
                        "do": [
                          {
                            "replace": {
                              "set": {
                                "done": true
                              }
                            }
                          }
                        ]
                      }
                    }
                  ]
                }
                """,
                Map.of("run", false)
            )
        ).isEqualTo(new Execution(Map.of("run", false), List.of()));
    }

    @Test
    void givenNestedForTasks_thenInnerLoopSeesOuterVariables(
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
                      "rows": {
                        "for": {
                          "each": "row",
                          "in": [
                            1,
                            2
                          ]
                        },
                        "do": [
                          {
                            "columns": {
                              "for": {
                                "each": "column",
                                "in": [
                                  "a",
                                  "b"
                                ]
                              },
                              "do": [
                                {
                                  "append": {
                                    "set": {
                                      "steps": "${ .steps + [[$row, $column]] }"
                                    }
                                  }
                                }
                              ]
                            }
                          }
                        ]
                      }
                    }
                  ]
                }
                """
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "steps",
                    List.of(
                        List.of(1, "a"),
                        List.of(1, "b"),
                        List.of(2, "a"),
                        List.of(2, "b")
                    )
                ),
                List.of()
            )
        );
    }

    @Test
    void givenTaskAfterForTask_thenLoopVariablesAreNotAvailable(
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
                      "loop": {
                        "for": {
                          "in": [
                            1
                          ]
                        },
                        "do": [
                      ]
                    }
                  },
                  {
                    "after": {
                      "set": {
                        "value": "${ $item }"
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
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/expression"
                )
            );
    }

    @Test
    void givenInExpressionEvaluatingToObject_thenWorkflowFaults(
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
                      "loop": {
                        "for": {
                          "in": "${ .items }"
                        },
                        "do": [
                      ]
                    }
                  }
                ]
                }
                """,
                Map.of("items", Map.of("key", "value"))
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                )
            );
    }

    @Test
    void givenInExpressionEvaluatingToString_thenWorkflowFaults(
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
                      "loop": {
                        "for": {
                          "in": "${ .items }"
                        },
                        "do": [
                      ]
                    }
                  }
                ]
                }
                """,
                Map.of("items", "abc")
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                )
            );
    }

    @Test
    void givenInExpressionEvaluatingToNull_thenWorkflowFaults(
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
                      "loop": {
                        "for": {
                          "in": "${ .missing }"
                        },
                        "do": [
                      ]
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
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                )
            );
    }

    @Test
    void givenWhileEvaluatingToString_thenWorkflowFaults(Workflows workflows) {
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
                      "loop": {
                        "for": {
                          "in": [
                            1
                          ]
                        },
                        "while": "${ .run }",
                        "do": [
                      ]
                    }
                  }
                ]
                }
                """,
                Map.of("run", "true")
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                )
            );
    }

    @Test
    void givenWhileEvaluatingToNumber_thenWorkflowFaults(Workflows workflows) {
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
                      "loop": {
                        "for": {
                          "in": [
                            1
                          ]
                        },
                        "while": "${ .run }",
                        "do": [
                      ]
                    }
                  }
                ]
                }
                """,
                Map.of("run", 1)
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                )
            );
    }

    @Test
    void givenWhileEvaluatingToNull_thenWorkflowFaults(Workflows workflows) {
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
                      "loop": {
                        "for": {
                          "in": [
                            1
                          ]
                        },
                        "while": "${ .missing }",
                        "do": [
                      ]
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
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                )
            );
    }

    @Test
    void givenInputFrom_thenInExpressionIsEvaluatedAgainstTransformedInput(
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
                      "loop": {
                        "input": {
                          "from": "${ .order }"
                        },
                        "for": {
                          "in": "${ .items }"
                        },
                        "do": [
                          {
                            "append": {
                              "set": {
                                "steps": "${ .steps + [$item] }"
                              }
                            }
                          }
                        ]
                      }
                    }
                  ]
                }
                """,
                Map.of("order", Map.of("items", List.of(1, 2, 3)))
            )
        ).isEqualTo(
            new Execution(Map.of("steps", List.of(1, 2, 3)), List.of())
        );
    }

    @Test
    void givenInputFrom_thenWhileIsEvaluatedAgainstTransformedInput(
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
                      "loop": {
                        "input": {
                          "from": "${ .wrapper }"
                        },
                        "for": {
                          "in": [
                            1,
                            2
                          ]
                        },
                        "while": "${ .stop != true }",
                        "do": [
                          {
                            "markRan": {
                              "set": {
                                "ran": true
                              }
                            }
                          }
                        ]
                      }
                    }
                  ]
                }
                """,
                Map.of("stop", false, "wrapper", Map.of("stop", true))
            )
        ).isEqualTo(new Execution(Map.of("stop", true), List.of()));
    }

    @Test
    void givenForInExpression_thenExpressionHasArguments(Workflows workflows)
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
                      "loop": {
                        "input": {
                          "from": {
                            "items": [
                              10,
                              20
                            ]
                          }
                        },
                        "for": {
                          "in": "${ if ($context.key == \\"value\\") and ($input.items == [10, 20]) and ($workflow.id | type == \\"string\\") and ($workflow.definition.document.name == \\"workflow\\") and ($workflow.input.key == \\"value\\") and ($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\") and ($task.name == \\"loop\\") and ($task.input.key == \\"value\\") and ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") then .items else [] end }"
                        },
                        "do": [
                          {
                            "append": {
                              "set": {
                                "steps": "${ .steps + [$item] }"
                              }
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
        ).isEqualTo(new Execution(Map.of("steps", List.of(10, 20)), List.of()));
    }

    @Test
    void givenForWhileExpression_thenExpressionHasArgumentsAndLoopVariables(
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
                      "loop": {
                        "input": {
                          "from": {
                            "transformed": "yes",
                            "steps": [
                          ]
                        }
                      },
                      "for": {
                        "each": "entry",
                        "in": [
                          "a",
                          "b"
                        ],
                        "at": "idx"
                      },
                      "while": "${ ($context.key == \\"value\\") and ($input.transformed == \\"yes\\") and ($workflow.id | type == \\"string\\") and ($workflow.definition.document.name == \\"workflow\\") and ($workflow.input.key == \\"value\\") and ($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\") and ($task.name == \\"loop\\") and ($task.input.key == \\"value\\") and ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") and ($entry == \\"a\\" or $entry == \\"b\\") and ($idx >= 0) and ((.steps | length) < 2) }",
                      "do": [
                        {
                          "append": {
                            "set": {
                              "transformed": "yes",
                              "steps": "${ .steps + [[$entry, $idx]] }"
                            }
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
        ).isEqualTo(
            new Execution(
                Map.of(
                    "transformed",
                    "yes",
                    "steps",
                    List.of(List.of("a", 0), List.of("b", 1))
                ),
                List.of()
            )
        );
    }

    @Test
    void givenForTaskWithNestedEnd_thenTerminatesEntireWorkflowImmediately(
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
                      "iterate": {
                        "for": {
                          "each": "item",
                          "in": ["first", "stop", "third"]
                        },
                        "do": [
                          {
                            "check": {
                              "if": "${ $item == \\"stop\\" }",
                              "set": {
                                "stoppedAt": "${ $item }"
                              },
                              "then": "end"
                            }
                          },
                          {
                            "record": {
                              "set": {
                                "lastCompleted": "${ $item }"
                              }
                            }
                          }
                        ]
                      }
                    },
                    {
                      "afterLoop": {
                        "set": {
                          "reachedAfterLoop": true
                        }
                      }
                    }
                  ]
                }
                """
            )
        ).isEqualTo(new Execution(Map.of("stoppedAt", "stop"), List.of()));
    }

    @Test
    void givenForTaskWithNestedExit_thenExitsCurrentIterationAndContinuesLoop(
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
                      "init": {
                        "set": {
                          "items": []
                        }
                      }
                    },
                    {
                      "iterate": {
                        "for": {
                          "each": "item",
                          "in": [1, 2, 3]
                        },
                        "do": [
                          {
                            "skipTwo": {
                              "if": "${ $item == 2 }",
                              "set": "${ . }",
                              "then": "exit"
                            }
                          },
                          {
                            "collect": {
                              "set": {
                                "items": "${ .items + [$item] }"
                              }
                            }
                          }
                        ]
                      }
                    },
                    {
                      "afterLoop": {
                        "set": {
                          "result": "${ .items }",
                          "completed": true
                        }
                      }
                    }
                  ]
                }
                """
            )
        ).isEqualTo(
            new Execution(
                Map.of("result", List.of(1, 3), "completed", true),
                List.of()
            )
        );
    }

    @Test
    void givenForTaskWithNestedTaskName_thenJumpsWithinSameIterationScope(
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
                      "init": {
                        "set": {
                          "log": []
                        }
                      }
                    },
                    {
                      "iterate": {
                        "for": {
                          "each": "item",
                          "in": ["a", "b"]
                        },
                        "do": [
                          {
                            "stepOne": {
                              "set": {
                                "log": "${ .log + [$item + \\":1\\"] }"
                              },
                              "then": "stepThree"
                            }
                          },
                          {
                            "stepTwo": {
                              "set": {
                                "log": "${ .log + [$item + \\":2\\"] }"
                              }
                            }
                          },
                          {
                            "stepThree": {
                              "set": {
                                "log": "${ .log + [$item + \\":3\\"] }"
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
        ).isEqualTo(
            new Execution(
                Map.of("log", List.of("a:1", "a:3", "b:1", "b:3")),
                List.of()
            )
        );
    }
}
