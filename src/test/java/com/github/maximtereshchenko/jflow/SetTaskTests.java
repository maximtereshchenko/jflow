package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class SetTaskTests {

    @Test
    void givenSetTask_thenInputEqualsSetPayload(Workflows workflows)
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
                       "setState": {
                         "set": {
                           "key": "value"
                         }
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenSetExpressionEvaluatingToScalar_thenOutputIsScalar(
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
                       "setColor": {
                         "set": "${ .color }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("color", "red")
            )
        ).isEqualTo(new Execution("red", List.of()));
    }

    @Test
    void givenSetExpressionEvaluatingToObject_thenOutputIsObject(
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
                       "setUser": {
                         "set": "${ .user }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("user", Map.of("id", 1, "name", "John"))
            )
        ).isEqualTo(new Execution(Map.of("id", 1, "name", "John"), List.of()));
    }

    @Test
    void givenSetExpressionEvaluatingToArray_thenOutputIsArray(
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
                       "setItems": {
                         "set": "${ .items }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("items", List.of("a", "b"))
            )
        ).isEqualTo(new Execution(List.of("a", "b"), List.of()));
    }

    @Test
    void givenSetNonExpressionString_thenOutputIsLiteral(Workflows workflows)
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
                       "setGreeting": {
                         "set": "hello"
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo(new Execution("hello", List.of()));
    }

    @Test
    void givenIfEvaluatingToTrue_thenSetTaskRuns(Workflows workflows)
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
                Map.of("run", true)
            )
        ).isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }

    @Test
    void givenIfEvaluatingToFalse_thenOutputEqualsInput(Workflows workflows)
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
                Map.of("run", false)
            )
        ).isEqualTo(new Execution(Map.of("run", false), List.of()));
    }

    @Test
    void givenIfEvaluatingToFalse_thenSetExpressionsAreNotEvaluated(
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
                         "if": "${ .run }",
                         "set": {
                           "key": "${ .run.missing }"
                         }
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
    void givenInputFromExpression_thenSetExpressionsAreEvaluatedAgainstTransformedInput(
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
                           "from": "${ .order }"
                         },
                         "set": {
                           "petId": "${ .id }"
                         }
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
                       "setValue": {
                         "if": "${ .run }",
                         "input": {
                           "from": "${ .run.missing }"
                         },
                         "set": {
                           "key": "value"
                         }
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
