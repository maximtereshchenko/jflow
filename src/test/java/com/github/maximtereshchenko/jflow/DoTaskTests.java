package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class DoTaskTests {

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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("steps", List.of(1, 2)), List.of())
            );
    }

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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("steps", List.of(1)), List.of()));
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
                        "do": [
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("steps", List.of(1, 2, 3)), List.of())
            );
    }
}
