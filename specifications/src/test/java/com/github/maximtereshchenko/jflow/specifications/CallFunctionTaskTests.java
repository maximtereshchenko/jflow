package com.github.maximtereshchenko.jflow.specifications;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class CallFunctionTaskTests {

    @Test
    void givenFunctionInUseFunctions_whenCalledWithArguments_thenEvaluatesWithInput(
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
                  "use": {
                    "functions": {
                      "formatGreeting": {
                        "set": {
                          "greeting": "${ \\"Hello, \\" + .name }"
                        }
                      }
                    }
                  },
                  "do": [
                    {
                      "greetUser": {
                        "call": "formatGreeting",
                        "with": {
                          "name": "${ .user.name }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("user", Map.of("name", "Ada"))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("greeting", "Hello, Ada"), List.of()));
    }

    @Test
    void givenFunctionInUseFunctions_whenCalledWithoutWithClause_thenExecutesUsingTaskInput(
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
                  "use": {
                    "functions": {
                      "echoPayload": {
                        "set": "${ . }"
                      }
                    }
                  },
                  "do": [
                    {
                      "echo": {
                        "call": "echoPayload"
                      }
                    }
                  ]
                }
                """,
                Map.of("id", 42, "active", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("id", 42, "active", true), List.of()));
    }

    @Test
    void givenReusableFunction_whenCalledMultipleTimesInSequence_thenAppliesEachCallArguments(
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
                  "use": {
                    "functions": {
                      "addToTotal": {
                        "set": "${ $context + { total: (($context.total // 0) + .delta) } }"
                      }
                    }
                  },
                  "do": [
                    {
                      "firstAdd": {
                        "call": "addToTotal",
                        "with": {
                          "delta": 10
                        },
                        "export": {
                          "as": "${ . }"
                        }
                      }
                    },
                    {
                      "secondAdd": {
                        "call": "addToTotal",
                        "with": {
                          "delta": 25
                        },
                        "export": {
                          "as": "${ . }"
                        }
                      }
                    },
                    {
                      "finalTotal": {
                        "set": "${ $context.total }"
                      }
                    }
                  ]
                }
                """
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .extracting(Execution::output)
            .isEqualTo(35);
    }
}
