package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class ExpressionTests {

    @Test
    void givenNonExpressionString_thenValueIsLiteral(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", ".key"));
    }

    @Test
    void givenExpressionWithSurroundingWhitespace_thenExpressionIsEvaluated(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("taskKey", "value"));
    }

    @Test
    void givenPartialInterpolation_thenValueIsLiteral(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", "Hello ${ .name }"));
    }

    @Test
    void givenExpressionInInputData_thenItIsNotEvaluated(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", "${ .secret }"));
    }

    @Test
    void givenExpressionSelectingString_thenValueIsString(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", "John"));
    }

    @Test
    void givenExpressionSelectingNumber_thenValueIsNumber(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", 42));
    }

    @Test
    void givenExpressionSelectingBoolean_thenValueIsBoolean(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", true));
    }

    @Test
    void givenExpressionSelectingMissingField_thenValueIsNull(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Collections.singletonMap("value", null));
    }

    @Test
    void givenExpressionComputingNumber_thenValueIsResult(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", 3));
    }

    @Test
    void givenExpressionConcatenatingStrings_thenValueIsResult(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", "John Doe"));
    }

    @Test
    void givenExpressionSelectingObject_thenValueIsObject(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", Map.of("id", 1, "name", "John")));
    }

    @Test
    void givenExpressionSelectingArray_thenValueIsArray(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", List.of(1, "two", Map.of("three", 3))));
    }

    @Test
    void givenExpressionConstructingObject_thenValueIsObject(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", Map.of("id", 1, "active", true)));
    }

    @Test
    void givenExpressionConstructingArray_thenValueIsArray(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", List.of(1, 2)));
    }

    @Test
    void givenIdentityExpression_thenValueIsWholeInput(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", Map.of("key", "value")));
    }

    @Test
    void givenExpressionEmittingMultipleValues_thenValueIsArray(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", List.of(1, 2, 3)));
    }

    @Test
    void givenExpressionEmittingNoValue_thenValueIsNull(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Collections.singletonMap("value", null));
    }

    @Test
    void givenExpressionEmittingSingleArray_thenValueIsNotWrapped(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", List.of(1)));
    }

    @Test
    void givenLiteralsAndExpressions_thenBothAreSet(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(
            Map.of(
                "shape",
                "circle",
                "size",
                Map.of("width", 6, "height", 6),
                "fill",
                Map.of("red", 69, "green", 69, "blue", 69)
            )
        );
    }

    @Test
    void givenExpressionInNestedObject_thenExpressionIsEvaluated(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(
            Map.of("outer", Map.of("inner", "value", "literal", "text"))
        );
    }

    @Test
    void givenExpressionInArrayElement_thenExpressionIsEvaluated(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("list", List.of("value", "literal")));
    }

    @Test
    void givenContextExpression_thenValueIsFromWorkflowInput(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", "value"));
    }

    @Test
    void givenSetTask_thenContextIsUnchanged(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", "value"));
    }

    @Test
    void givenTaskInputAndContextDiverge_thenExpressionsReadEach(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("fromInput", "changed", "fromContext", "original"));
    }

    @Test
    void givenInputArgument_thenValueEqualsTaskInput(Workflows workflows)
        throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(
            Map.of("dot", "fromPreviousTask", "input", "fromPreviousTask")
        );
    }

    @Test
    void givenWorkflowInputArgument_thenValueIsRawWorkflowInput(
        Workflows workflows
    ) throws IOException {
        assertThat(
            workflows.start(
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
        ).isEqualTo(Map.of("value", "original"));
    }

    @Test
    void givenInvalidExpressionSyntax_thenWorkflowFaults(Workflows workflows) {
        assertThatThrownBy(() ->
            workflows.start(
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
    void givenExpressionErrorAfterValue_thenWorkflowFaults(
        Workflows workflows
    ) {
        assertThatThrownBy(() ->
            workflows.start(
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
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/expression"
                )
            );
    }
}
