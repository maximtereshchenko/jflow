package com.github.maximtereshchenko.jflow.specifications;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.semver4j.Semver;

@ExtendWith(JFlowExtension.class)
final class DoTaskTests {

    @Test
    void givenDoTask_thenFirstSubtaskInputEqualsDoTaskInput(Workflows workflows)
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
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("steps", List.of(1))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("steps", List.of(1, 2)), List.of()));
    }

    @Test
    void givenDoTask_thenOutputEqualsSubtaskOutput(Workflows workflows) throws IOException {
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("steps", List.of(1)), List.of()));
    }

    @Test
    void givenEmptyDoTask_thenOutputEqualsInput(Workflows workflows) throws IOException {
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
                  "outer": {
                    "do": [ ]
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
                Map.of("steps", List.of(1))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("steps", List.of(1)), List.of()));
    }

    @Test
    void givenMultipleSubtasks_thenSubtasksRunInDeclarationOrder(Workflows workflows)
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("steps", List.of(1, 2, 3)), List.of()));
    }
}
