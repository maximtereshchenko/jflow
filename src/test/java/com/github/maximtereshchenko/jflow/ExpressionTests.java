package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

import com.fasterxml.jackson.core.JsonPointer;
import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class ExpressionTests {

    @Test
    void givenContextExpression_thenValueIsFromWorkflowInput(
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
                      "setValue": {
                        "set": {
                          "value": "${ $context.key }"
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
            .isEqualTo(new Execution(Map.of("value", "value"), List.of()));
    }

    @Test
    void givenExportAs_thenExpressionHasArguments(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "raw": "value"
                        },
                        "output": {
                          "as": {
                            "transformed": "yes"
                          }
                        },
                        "export": {
                          "as": {
                            "hasContext": "${ $context.in == \\"value\\" }",
                            "hasInput": "${ $input.in == \\"value\\" }",
                            "hasWorkflowId": "${ $workflow.id | type == \\"string\\" }",
                            "hasWorkflowDefinition": "${ $workflow.definition.document.name == \\"workflow\\" }",
                            "hasWorkflowInput": "${ $workflow.input.in == \\"value\\" }",
                            "hasWorkflowStartedAt": "${ ($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\") }",
                            "hasTaskName": "${ $task.name == \\"setValue\\" }",
                            "hasTaskReference": "${ $task.reference == \\"/do/0/setValue\\" }",
                            "hasTaskDefinition": "${ ($task.definition | type == \\"object\\") and ($task.definition.set.raw == \\"value\\" ) }",
                            "hasTaskInput": "${ $task.input.in == \\"value\\" }",
                            "hasTaskOutput": "${ $task.output.raw == \\"value\\" }",
                            "hasTaskStartedAt": "${ ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") }",
                            "hasOutput": "${ $output.transformed == \\"yes\\" }"
                          }
                        }
                      }
                    },
                    {
                      "outputContext": {
                        "set": "${ $context }"
                      }
                    }
                  ]
                }
                """,
                Map.of("in", "value")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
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
                        Map.entry("hasTaskOutput", true),
                        Map.entry("hasTaskStartedAt", true),
                        Map.entry("hasOutput", true)
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenExpressionComputingNumber_thenValueIsResult(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ .a + .b }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("a", 1, "b", 2)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("value", 3), List.of()));
    }

    @Test
    void givenExpressionConcatenatingStrings_thenValueIsResult(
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
                      "setValue": {
                        "set": {
                          "value": "${ .first + \\" \\" + .last }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("first", "John", "last", "Doe")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("value", "John Doe"), List.of()));
    }

    @Test
    void givenExpressionConstructingArray_thenValueIsArray(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ [ .a, .b ] }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("a", 1, "b", 2)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("value", List.of(1, 2)), List.of())
            );
    }

    @Test
    void givenExpressionConstructingObject_thenValueIsObject(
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
                      "setValue": {
                        "set": {
                          "value": "${ { id: .user.id, active: true } }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("user", Map.of("id", 1, "name", "John"))
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("value", Map.of("id", 1, "active", true)),
                    List.of()
                )
            );
    }

    @Test
    void givenExpressionEmittingMultipleValues_thenValueIsArray(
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
                      "setValue": {
                        "set": {
                          "value": "${ .numbers[] }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("numbers", List.of(1, 2, 3))
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("value", List.of(1, 2, 3)), List.of())
            );
    }

    @Test
    void givenExpressionEmittingNoValue_thenValueIsNull(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ empty }"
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
            .isEqualTo(
                new Execution(
                    Collections.singletonMap("value", null),
                    List.of()
                )
            );
    }

    @Test
    void givenExpressionEmittingSingleArray_thenValueIsNotWrapped(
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
                      "setValue": {
                        "set": {
                          "value": "${ [ .numbers[0] ] }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("numbers", List.of(1, 2, 3))
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("value", List.of(1)), List.of()));
    }

    @Test
    void givenExpressionErrorAfterValue_thenWorkflowFaults(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ 1, error(\\"boom\\") }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("key", "value")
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
                    JsonPointer.compile("/do/0/setValue/set/value"),
                    "Invalid expression",
                    "Could not evaluate expression ' 1, error(\"boom\") '"
                )
            );
    }

    @Test
    void givenExpressionInArrayElement_thenExpressionIsEvaluated(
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
                      "setValue": {
                        "set": {
                          "list": [
                            "${ .key }",
                            "literal"
                          ]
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
            .isEqualTo(
                new Execution(
                    Map.of("list", List.of("value", "literal")),
                    List.of()
                )
            );
    }

    @Test
    void givenExpressionInInputData_thenItIsNotEvaluated(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ .key }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("key", "${ .secret }", "secret", "s3cr3t")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("value", "${ .secret }"), List.of())
            );
    }

    @Test
    void givenExpressionInNestedObject_thenExpressionIsEvaluated(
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
                      "setValue": {
                        "set": {
                          "outer": {
                            "inner": "${ .key }",
                            "literal": "text"
                          }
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
            .isEqualTo(
                new Execution(
                    Map.of(
                        "outer",
                        Map.of("inner", "value", "literal", "text")
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenExpressionSelectingArray_thenValueIsArray(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ .items }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("items", List.of(1, "two", Map.of("three", 3)))
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("value", List.of(1, "two", Map.of("three", 3))),
                    List.of()
                )
            );
    }

    @Test
    void givenExpressionSelectingBoolean_thenValueIsBoolean(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ .enabled }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("enabled", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("value", true), List.of()));
    }

    @Test
    void givenExpressionSelectingMissingField_thenValueIsNull(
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
                      "setValue": {
                        "set": {
                          "value": "${ .missing }"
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
            .isEqualTo(
                new Execution(
                    Collections.singletonMap("value", null),
                    List.of()
                )
            );
    }

    @Test
    void givenExpressionSelectingNumber_thenValueIsNumber(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ .count }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("count", 42)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("value", 42), List.of()));
    }

    @Test
    void givenExpressionSelectingObject_thenValueIsObject(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ .user }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("user", Map.of("id", 1, "name", "John"))
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("value", Map.of("id", 1, "name", "John")),
                    List.of()
                )
            );
    }

    @Test
    void givenExpressionSelectingString_thenValueIsString(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ .name }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("name", "John")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("value", "John"), List.of()));
    }

    @Test
    void givenExpressionWithSurroundingWhitespace_thenExpressionIsEvaluated(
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
                      "setValue": {
                        "set": {
                          "taskKey": "  ${ .key }  "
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
            .isEqualTo(new Execution(Map.of("taskKey", "value"), List.of()));
    }

    @Test
    void givenIdentityExpression_thenValueIsWholeInput(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ . }"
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
            .isEqualTo(
                new Execution(
                    Map.of("value", Map.of("key", "value")),
                    List.of()
                )
            );
    }

    @Test
    void givenIf_thenExpressionHasArguments(Workflows workflows)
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
                      "setValue": {
                        "if": "${ ($context.key == \\"value\\") and ($workflow.id | type == \\"string\\") and ($workflow.definition.document.name == \\"workflow\\") and ($workflow.input.key == \\"value\\") and ($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\") and ($task.name == \\"setValue\\") and ($task.reference == \\"/do/0/setValue\\") and ($task.definition | type == \\"object\\") and ($task.definition.set.success == true) and ($task.input.key == \\"value\\") and ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") }",
                        "set": {
                          "success": true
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
            .isEqualTo(new Execution(Map.of("success", true), List.of()));
    }

    @Test
    void givenIfEvaluatingToNull_thenWorkflowFaults(Workflows workflows)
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
                      "setValue": {
                        "if": "${ .missing }",
                        "set": {
                          "key": "value"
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/setValue/if"),
                    "Invalid expression result",
                    """
                    Expression '${ .missing }' evaluated to non-boolean:
                    null\
                    """
                )
            );
    }

    @Test
    void givenIfEvaluatingToNumber_thenWorkflowFaults(Workflows workflows)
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
                      "setValue": {
                        "if": "${ .run }",
                        "set": {
                          "key": "value"
                        }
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
                    JsonPointer.compile("/do/0/setValue/if"),
                    "Invalid expression result",
                    """
                    Expression '${ .run }' evaluated to non-boolean:
                    1\
                    """
                )
            );
    }

    @Test
    void givenIfEvaluatingToString_thenWorkflowFaults(Workflows workflows)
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
                      "setValue": {
                        "if": "${ .run }",
                        "set": {
                          "key": "value"
                        }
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
                    JsonPointer.compile("/do/0/setValue/if"),
                    "Invalid expression result",
                    """
                    Expression '${ .run }' evaluated to non-boolean:
                    "true"\
                    """
                )
            );
    }

    @Test
    void givenIfWithInvalidExpressionSyntax_thenWorkflowFaults(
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
                      "setValue": {
                        "if": "${ .run | }",
                        "set": {
                          "key": "value"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("run", true)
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
                    JsonPointer.compile("/do/0/setValue/if"),
                    "Invalid expression",
                    "Could not evaluate expression ' .run | '"
                )
            );
    }

    @Test
    void givenInputArgument_thenValueEqualsTaskInput(Workflows workflows)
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
                          "key": "fromPreviousTask"
                        }
                      }
                    },
                    {
                      "second": {
                        "set": {
                          "dot": "${ .key }",
                          "input": "${ $input.key }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("key", "original")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "dot",
                        "fromPreviousTask",
                        "input",
                        "fromPreviousTask"
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenInputFrom_thenExpressionHasArguments(Workflows workflows)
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
                      "setValue": {
                        "input": {
                          "from": "${ { hasContext: ($context.key == \\"value\\"), hasWorkflowId: ($workflow.id | type == \\"string\\"), hasWorkflowDefinition: ($workflow.definition.document.name == \\"workflow\\"), hasWorkflowInput: ($workflow.input.key == \\"value\\"), hasWorkflowStartedAt: (($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\")), hasTaskName: ($task.name == \\"setValue\\"), hasTaskReference: ($task.reference == \\"/do/0/setValue\\"), hasTaskDefinition: (($task.definition | type == \\"object\\") and ($task.definition.set == \\"${ . }\\")), hasTaskInput: ($task.input.key == \\"value\\"), hasTaskStartedAt: (($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\")) } }"
                        },
                        "set": "${ . }"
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
                        "hasContext",
                        true,
                        "hasWorkflowId",
                        true,
                        "hasWorkflowDefinition",
                        true,
                        "hasWorkflowInput",
                        true,
                        "hasWorkflowStartedAt",
                        true,
                        "hasTaskName",
                        true,
                        "hasTaskReference",
                        true,
                        "hasTaskDefinition",
                        true,
                        "hasTaskInput",
                        true,
                        "hasTaskStartedAt",
                        true
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenInputFrom_thenInputArgumentEqualsTransformedInput(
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
                      "setValue": {
                        "input": {
                          "from": "${ .order }"
                        },
                        "set": {
                          "value": "${ $input }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("order", Map.of("id", "1"), "extra", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("value", Map.of("id", "1")), List.of())
            );
    }

    @Test
    void givenInputFrom_thenTaskInputArgumentEqualsRawInput(Workflows workflows)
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
                      "setValue": {
                        "input": {
                          "from": "${ .order }"
                        },
                        "set": {
                          "raw": "${ $task.input }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("order", Map.of("id", "1"), "extra", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "raw",
                        Map.of("order", Map.of("id", "1"), "extra", true)
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenInputFromEmittingMultipleValues_thenTransformedInputIsArray(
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
                      "setValues": {
                        "input": {
                          "from": "${ .items[] }"
                        },
                        "set": {
                          "values": "${ . }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("items", List.of(1, 2))
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("values", List.of(1, 2)), List.of())
            );
    }

    @Test
    void givenInputFromObject_thenExpressionsInObjectAreEvaluated(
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
                      "setPetId": {
                        "input": {
                          "from": {
                            "id": "${ .order.id }",
                            "source": "order"
                          }
                        },
                        "set": {
                          "petId": "${ .id }",
                          "source": "${ .source }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("order", Map.of("id", "1"), "extra", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("petId", "1", "source", "order"),
                    List.of()
                )
            );
    }

    @Test
    void givenInputFromWithInvalidExpressionSyntax_thenWorkflowFaults(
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
                      "setValue": {
                        "input": {
                          "from": "${ .order | }"
                        },
                        "set": {
                          "key": "value"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("order", Map.of("id", "1"), "extra", true)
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
                    JsonPointer.compile("/do/0/setValue/input/from"),
                    "Invalid expression",
                    "Could not evaluate expression ' .order | '"
                )
            );
    }

    @Test
    void givenInvalidExpressionSyntax_thenWorkflowFaults(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "${ .key | }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("key", "value")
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
                    JsonPointer.compile("/do/0/setValue/set/value"),
                    "Invalid expression",
                    "Could not evaluate expression ' .key | '"
                )
            );
    }

    @Test
    void givenLiteralsAndExpressions_thenBothAreSet(Workflows workflows)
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
                      "setShape": {
                        "set": {
                          "shape": "circle",
                          "size": "${ .configuration.size }",
                          "fill": "${ .configuration.fill }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of(
                    "configuration",
                    Map.of(
                        "size",
                        Map.of("width", 6, "height", 6),
                        "fill",
                        Map.of("red", 69, "green", 69, "blue", 69)
                    )
                )
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "shape",
                        "circle",
                        "size",
                        Map.of("width", 6, "height", 6),
                        "fill",
                        Map.of("red", 69, "green", 69, "blue", 69)
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenNonExpressionString_thenValueIsLiteral(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": ".key"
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
            .isEqualTo(new Execution(Map.of("value", ".key"), List.of()));
    }

    @Test
    void givenOutputAs_thenExpressionHasArguments(Workflows workflows)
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
                      "setValue": {
                        "input": {
                          "from": {
                            "transformed": "yes"
                          }
                        },
                        "set": {
                          "raw": "output"
                        },
                        "output": {
                          "as": {
                            "hasContext": "${ $context.key == \\"value\\" }",
                            "hasInput": "${ $input.transformed == \\"yes\\" }",
                            "hasWorkflowId": "${ $workflow.id | type == \\"string\\" }",
                            "hasWorkflowDefinition": "${ $workflow.definition.document.name == \\"workflow\\" }",
                            "hasWorkflowInput": "${ $workflow.input.key == \\"value\\" }",
                            "hasWorkflowStartedAt": "${ ($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\") }",
                            "hasTaskName": "${ $task.name == \\"setValue\\" }",
                            "hasTaskReference": "${ $task.reference == \\"/do/0/setValue\\" }",
                            "hasTaskDefinition": "${ ($task.definition | type == \\"object\\") and ($task.definition.set.raw == \\"output\\") }",
                            "hasTaskInput": "${ $task.input.key == \\"value\\" }",
                            "hasTaskOutput": "${ $task.output.raw == \\"output\\" }",
                            "hasTaskStartedAt": "${ ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") }"
                          }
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
            .isEqualTo(
                new Execution(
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
                        Map.entry("hasTaskOutput", true),
                        Map.entry("hasTaskStartedAt", true)
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenPartialInterpolation_thenValueIsLiteral(Workflows workflows)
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
                      "setValue": {
                        "set": {
                          "value": "Hello ${ .name }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("name", "John")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(Map.of("value", "Hello ${ .name }"), List.of())
            );
    }

    @Test
    void givenSetTask_thenContextIsUnchanged(Workflows workflows)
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
                          "other": "x"
                        }
                      }
                    },
                    {
                      "second": {
                        "set": {
                          "value": "${ $context.key }"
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
            .isEqualTo(new Execution(Map.of("value", "value"), List.of()));
    }

    @Test
    void givenTaskDefinition_thenExpressionHasArguments(Workflows workflows)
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
                      "setValue": {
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
                          "hasTaskName": "${ $task.name == \\"setValue\\" }",
                          "hasTaskReference": "${ $task.reference == \\"/do/0/setValue\\" }",
                          "hasTaskDefinition": "${ ($task.definition | type == \\"object\\") and ($task.definition.set.hasTaskName == \\"${ $task.name == \\\\\\"setValue\\\\\\" }\\") }",
                          "hasTaskInput": "${ ($task.input.key == \\"value\\") and ($task.input.transformed == null) }",
                          "hasTaskStartedAt": "${ ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") }"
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
            .isEqualTo(
                new Execution(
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
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenTaskInputAndContextDiverge_thenExpressionsReadEach(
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
                          "key": "changed"
                        }
                      }
                    },
                    {
                      "second": {
                        "set": {
                          "fromInput": "${ .key }",
                          "fromContext": "${ $context.key }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("key", "original")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of("fromInput", "changed", "fromContext", "original"),
                    List.of()
                )
            );
    }

    @Test
    void givenWorkflowInputArgument_thenValueIsRawWorkflowInput(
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
                          "key": "changed"
                        }
                      }
                    },
                    {
                      "second": {
                        "set": {
                          "value": "${ $workflow.input.key }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("key", "original")
            )
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(new Execution(Map.of("value", "original"), List.of()));
    }
}
