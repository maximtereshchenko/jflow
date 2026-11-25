package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class DoTaskTests {

    @Test
    void givenDoTask_thenOutputEqualsSubtaskOutput(Workflows workflows)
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
                       "outer": {
                         "do": [
                           {
                             "first": {
                               "set": {
                                 "steps": "${ .steps + [1] }"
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
        ).isEqualTo(new Execution(Map.of("steps", List.of(1)), List.of()));
    }

    @Test
    void givenEmptyDoTask_thenOutputEqualsInput(Workflows workflows)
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
                       "outer": {
                         "do": [ ]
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
    void givenDoTask_thenFirstSubtaskInputEqualsDoTaskInput(Workflows workflows)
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
                       "outer": {
                         "do": [
                           {
                             "second": {
                               "set": {
                                 "steps": "${ .steps + [2] }"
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
        ).isEqualTo(new Execution(Map.of("steps", List.of(1, 2)), List.of()));
    }

    @Test
    void givenTaskBeforeDoTask_thenDoTaskInputEqualsPreviousOutput(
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
                           "steps": "${ .steps + [1] }"
                         }
                       }
                     },
                     {
                       "outer": {
                         "do": [
                           {
                             "second": {
                               "set": {
                                 "steps": "${ .steps + [2] }"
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
    void givenTaskAfterDoTask_thenInputEqualsDoTaskOutput(Workflows workflows)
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
                       "outer": {
                         "do": [
                           {
                             "first": {
                               "set": {
                                 "steps": "${ .steps + [1] }"
                               }
                             }
                           }
                         ]
                       }
                     },
                     {
                       "second": {
                         "set": {
                           "steps": "${ .steps + [2] }"
                         }
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(new Execution(Map.of("steps", List.of(1, 2)), List.of()));
    }

    @Test
    void givenMultipleSubtasks_thenSubtasksRunInDeclarationOrder(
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
                       "outer": {
                         "do": [
                           {
                             "first": {
                               "set": {
                                 "steps": "${ .steps + [1] }"
                               }
                             }
                           },
                           {
                             "second": {
                               "set": {
                                 "steps": "${ .steps + [2] }"
                               }
                             }
                           },
                           {
                             "third": {
                               "set": {
                                 "steps": "${ .steps + [3] }"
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
    void givenSiblingDoTasks_thenRunSequentially(Workflows workflows)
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
                       "firstGroup": {
                         "do": [
                           {
                             "first": {
                               "set": {
                                 "steps": "${ .steps + [1] }"
                               }
                             }
                           },
                           {
                             "second": {
                               "set": {
                                 "steps": "${ .steps + [2] }"
                               }
                             }
                           }
                         ]
                       }
                     },
                     {
                       "secondGroup": {
                         "do": [
                           {
                             "third": {
                               "set": {
                                 "steps": "${ .steps + [3] }"
                               }
                             }
                           },
                           {
                             "fourth": {
                               "set": {
                                 "steps": "${ .steps + [4] }"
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
            new Execution(Map.of("steps", List.of(1, 2, 3, 4)), List.of())
        );
    }

    @Test
    void givenNestedDoTasks_thenRunInDeclarationOrder(Workflows workflows)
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
                           "steps": "${ .steps + [1] }"
                         }
                       }
                     },
                     {
                       "outer": {
                         "do": [
                           {
                             "second": {
                               "set": {
                                 "steps": "${ .steps + [2] }"
                               }
                             }
                           },
                           {
                             "inner": {
                               "do": [
                                 {
                                   "third": {
                                     "set": {
                                       "steps": "${ .steps + [3] }"
                                     }
                                   }
                                 }
                               ]
                             }
                           },
                           {
                             "fourth": {
                               "set": {
                                 "steps": "${ .steps + [4] }"
                               }
                             }
                           }
                         ]
                       }
                     },
                     {
                       "fifth": {
                         "set": {
                           "steps": "${ .steps + [5] }"
                         }
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(
            new Execution(Map.of("steps", List.of(1, 2, 3, 4, 5)), List.of())
        );
    }

    @Test
    void givenSubtaskReplacingInput_thenDoTaskOutputEqualsLastSubtaskOutput(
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
                       "outer": {
                         "do": [
                           {
                             "first": {
                               "set": {
                                 "steps": "${ .steps + [1] }"
                               }
                             }
                           },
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
                """
            )
        ).isEqualTo(new Execution(Map.of("done", true), List.of()));
    }

    @Test
    void givenIfEvaluatingToTrue_thenSubtasksRun(Workflows workflows)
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
                       "outer": {
                         "if": "${ .run }",
                         "do": [
                           {
                             "inner": {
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
                Map.of("run", true)
            )
        ).isEqualTo(new Execution(Map.of("done", true), List.of()));
    }

    @Test
    void givenIfEvaluatingToFalse_thenSubtasksAreSkipped(Workflows workflows)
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
                       "outer": {
                         "if": "${ .run }",
                         "do": [
                           {
                             "inner": {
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
    void givenSubtaskWithIfEvaluatingToFalse_thenOnlyThatSubtaskIsSkipped(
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
                       "outer": {
                         "do": [
                           {
                             "first": {
                               "set": {
                                 "steps": "${ .steps + [1] }",
                                 "run": false
                               }
                             }
                           },
                           {
                             "second": {
                               "if": "${ .run }",
                               "set": {
                                 "steps": "${ .steps + [2] }",
                                 "run": "${ .run }"
                               }
                             }
                           },
                           {
                             "third": {
                               "set": {
                                 "steps": "${ .steps + [3] }"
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
        ).isEqualTo(new Execution(Map.of("steps", List.of(1, 3)), List.of()));
    }

    @Test
    void givenIfOnNestedDoTask_thenIfIsEvaluatedAgainstPreviousSubtaskOutput(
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
                       "outer": {
                         "do": [
                           {
                             "first": {
                               "set": {
                                 "run": false
                               }
                             }
                           },
                           {
                             "nested": {
                               "if": "${ .run }",
                               "do": [
                                 {
                                   "inner": {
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
                     }
                   ]
                 }
                """,
                Map.of("run", true)
            )
        ).isEqualTo(new Execution(Map.of("run", false), List.of()));
    }

    @Test
    void givenInputFrom_thenFirstSubtaskInputEqualsTransformedInput(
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
                       "process": {
                         "input": {
                           "from": "${ .order }"
                         },
                         "do": [
                           {
                             "setPetId": {
                               "set": {
                                 "petId": "${ .id }"
                               }
                             }
                           }
                         ]
                       }
                     }
                   ]
                 }
                """,
                Map.of("order", Map.of("id", "1"), "extra", true)
            )
        ).isEqualTo(new Execution(Map.of("petId", "1"), List.of()));
    }

    @Test
    void givenEmptyDoTaskWithInputFrom_thenOutputEqualsTransformedInput(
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
                       "process": {
                         "input": {
                           "from": "${ .order }"
                         },
                         "do": []
                       }
                     }
                   ]
                 }
                """,
                Map.of("order", Map.of("id", "1"), "extra", true)
            )
        ).isEqualTo(new Execution(Map.of("id", "1"), List.of()));
    }

    @Test
    void givenInputFrom_thenSubtaskTaskInputArgumentEqualsTransformedInput(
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
                       "process": {
                         "input": {
                           "from": "${ .order }"
                         },
                         "do": [
                           {
                             "setRaw": {
                               "set": {
                                 "raw": "${ $task.input }"
                               }
                             }
                           }
                         ]
                       }
                     }
                   ]
                 }
                """,
                Map.of("order", Map.of("id", "1"), "extra", true)
            )
        ).isEqualTo(new Execution(Map.of("raw", Map.of("id", "1")), List.of()));
    }

    @Test
    void givenSubtaskWithInputFrom_thenFromIsEvaluatedAgainstPreviousSubtaskOutput(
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
                       "process": {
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
                     }
                   ]
                 }
                """,
                Map.of("wrapped", Map.of("key", "input"))
            )
        ).isEqualTo(new Execution(Map.of("result", "first"), List.of()));
    }

    @Test
    void givenNestedDoTasksWithInputFrom_thenTransformationsCompose(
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
                       "outer": {
                         "input": {
                           "from": "${ .a }"
                         },
                         "do": [
                           {
                             "inner": {
                               "input": {
                                 "from": "${ .b }"
                               },
                               "do": [
                                 {
                                   "setValue": {
                                     "set": {
                                       "value": "${ . }"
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
                """,
                Map.of("a", Map.of("b", "value"))
            )
        ).isEqualTo(new Execution(Map.of("value", "value"), List.of()));
    }

    @Test
    void givenIfEvaluatingToFalse_thenInputFromIsNotEvaluated(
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
                       "process": {
                         "if": "${ .run }",
                         "input": {
                           "from": "${ .run.missing }"
                         },
                         "do": [
                           {
                             "setDone": {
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
}
