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
final class SetTaskTests {

    @Test
    void givenSetExpressionEvaluatingToArray_thenOutputIsArray(Workflows workflows)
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
                  "setItems": {
                    "set": "${ .items }"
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
                Map.of("items", List.of("a", "b"))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(List.of("a", "b"), List.of()));
    }

    @Test
    void givenSetExpressionEvaluatingToObject_thenOutputIsObject(Workflows workflows)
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
                  "setUser": {
                    "set": "${ .user }"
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
                Map.of("user", Map.of("id", 1, "name", "John"))
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("id", 1, "name", "John"), List.of()));
    }

    @Test
    void givenSetExpressionEvaluatingToScalar_thenOutputIsScalar(Workflows workflows)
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
                  "setColor": {
                    "set": "${ .color }"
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
                Map.of("color", "red")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("red", List.of()));
    }

    @Test
    void givenSetNonExpressionString_thenOutputIsLiteral(Workflows workflows) throws IOException {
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
                  "setGreeting": {
                    "set": "hello"
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("hello", List.of()));
    }

    @Test
    void givenSetTask_thenInputEqualsSetPayload(Workflows workflows) throws IOException {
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
                  "setState": {
                    "set": {
                      "key": "value"
                    }
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of("key", "value"), List.of()));
    }
}
