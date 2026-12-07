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
final class ForTaskTests {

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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("steps", List.of(1)), List.of()));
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("stoppedAt", "stop"), List.of()));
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("log", List.of("a:1", "a:3", "b:1", "b:3")),
                    List.of()
                )
            );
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("steps", List.of("a", "b")), List.of())
            );
    }

    @Test
    void givenInExpressionEvaluatingToNull_thenWorkflowFaults(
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
                    JsonPointer.compile("/do/0/loop/for/in"),
                    "Invalid expression result",
                    """
                    Expression '${ .missing }' evaluated to non-array:
                    null\
                    """
                )
            );
    }

    @Test
    void givenInExpressionEvaluatingToObject_thenWorkflowFaults(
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
                      ]
                    }
                  }
                ]
                }
                """,
                Map.of("items", Map.of("key", "value"))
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
                    JsonPointer.compile("/do/0/loop/for/in"),
                    "Invalid expression result",
                    """
                    Expression '${ .items }' evaluated to non-array:
                    {
                      "key" : "value"
                    }\
                    """
                )
            );
    }

    @Test
    void givenInExpressionEvaluatingToString_thenWorkflowFaults(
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
                      ]
                    }
                  }
                ]
                }
                """,
                Map.of("items", "abc")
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
                    JsonPointer.compile("/do/0/loop/for/in"),
                    "Invalid expression result",
                    """
                    Expression '${ .items }' evaluated to non-array:
                    "abc"\
                    """
                )
            );
    }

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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("steps", List.of(1, 2, 3)), List.of())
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("stop", true), List.of()));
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("steps", List.of("a1", "a2", "b1", "b2")),
                    List.of()
                )
            );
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("steps", List.of(0, 1, 2)), List.of())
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("steps", List.of(1, 2)), List.of())
            );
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("last", 3), List.of()));
    }

    @Test
    void givenTaskAfterForTask_thenLoopVariablesAreNotAvailable(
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
                    JsonPointer.compile("/do/1/after/set/value"),
                    "Invalid expression",
                    "Could not evaluate expression ' $item '"
                )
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("steps", List.of(1, 2)), List.of())
            );
    }

    @Test
    void givenWhileEvaluatingToNull_thenWorkflowFaults(Workflows workflows)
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
                    JsonPointer.compile("/do/0/loop/while"),
                    "Invalid expression result",
                    """
                    Expression '${ .missing }' evaluated to non-boolean:
                    null\
                    """
                )
            );
    }

    @Test
    void givenWhileEvaluatingToNumber_thenWorkflowFaults(Workflows workflows)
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
                    JsonPointer.compile("/do/0/loop/while"),
                    "Invalid expression result",
                    """
                    Expression '${ .run }' evaluated to non-boolean:
                    1\
                    """
                )
            );
    }

    @Test
    void givenWhileEvaluatingToString_thenWorkflowFaults(Workflows workflows)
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
                    JsonPointer.compile("/do/0/loop/while"),
                    "Invalid expression result",
                    """
                    Expression '${ .run }' evaluated to non-boolean:
                    "true"\
                    """
                )
            );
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("run", false), List.of()));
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("steps", List.of(1, 2)), List.of())
            );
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("steps", List.of(1, 2)), List.of())
            );
    }
}
