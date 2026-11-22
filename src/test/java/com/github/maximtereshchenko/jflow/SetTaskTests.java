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
        ).isEqualTo(Map.of("key", "value"));
    }

    @Test
    void givenSetExpressionEvaluatingToScalar_thenOutputIsScalar(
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
                       "setColor": {
                         "set": "${ .color }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("color", "red")
            )
        ).isEqualTo("red");
    }

    @Test
    void givenSetExpressionEvaluatingToObject_thenOutputIsObject(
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
                       "setUser": {
                         "set": "${ .user }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("user", Map.of("id", 1, "name", "John"))
            )
        ).isEqualTo(Map.of("id", 1, "name", "John"));
    }

    @Test
    void givenSetExpressionEvaluatingToArray_thenOutputIsArray(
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
                       "setItems": {
                         "set": "${ .items }"
                       }
                     }
                   ]
                 }
                """,
                Map.of("items", List.of("a", "b"))
            )
        ).isEqualTo(List.of("a", "b"));
    }

    @Test
    void givenSetNonExpressionString_thenOutputIsLiteral(Workflows workflows)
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
                       "setGreeting": {
                         "set": "hello"
                       }
                     }
                   ]
                 }
                """
            )
        ).isEqualTo("hello");
    }
}
