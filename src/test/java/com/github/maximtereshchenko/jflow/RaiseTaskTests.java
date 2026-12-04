package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

import com.fasterxml.jackson.core.JsonPointer;
import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.net.URI;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(JFlowExtension.class)
final class RaiseTaskTests {

    @Test
    void givenInlineErrorDefinition_thenWorkflowFaultsWithErrorDescriptor(
        Workflows workflows
    ) {
        assertThatThrownBy(() ->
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
                      "failTask": {
                        "raise": {
                          "error": {
                            "type": "https://example.com/errors/invalid-input",
                            "status": 400,
                            "title": "Invalid Input",
                            "detail": "Field is required",
                            "instance": "/failTask"
                          }
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create("https://example.com/errors/invalid-input"),
                    400,
                    JsonPointer.compile("/failTask"),
                    "Invalid Input",
                    "Field is required"
                )
            );
    }

    @Test
    void givenRuntimeExpressionsInError_thenEvaluatesExpressionsFromInput(
        Workflows workflows
    ) {
        assertThatThrownBy(() ->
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
                      "raiseDynamicError": {
                        "raise": {
                          "error": {
                            "type": "https://example.com/errors/validation",
                            "status": 422,
                            "title": "${ .title }",
                            "detail": "${ .reason }",
                            "instance": "/raiseDynamicError"
                          }
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of(
                    "title",
                    "Validation Failed",
                    "reason",
                    "Amount must be positive"
                )
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create("https://example.com/errors/validation"),
                    422,
                    JsonPointer.compile("/raiseDynamicError"),
                    "Validation Failed",
                    "Amount must be positive"
                )
            );
    }

    @Test
    void givenSubsequentTaskAfterRaise_thenSubsequentTaskIsNotExecuted(
        Workflows workflows
    ) {
        assertThatThrownBy(() ->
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
                      "failFirst": {
                        "raise": {
                          "error": {
                            "type": "https://open-workflow-specification.org/spec/1.0.0/errors/runtime",
                            "status": 500,
                            "detail": "Halted immediately"
                          }
                        }
                      }
                    },
                    {
                      "afterFailure": {
                        "set": {
                          "reached": true
                        }
                      }
                    }
                  ]
                }
                """
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .asInstanceOf(type(ApplicationFailure.class))
            .extracting(ApplicationFailure::getDetails)
            .extracting(details -> details.get(ErrorDescriptor.class))
            .isEqualTo(
                new ErrorDescriptor(
                    URI.create(
                        "https://open-workflow-specification.org/spec/1.0.0/errors/runtime"
                    ),
                    500,
                    null,
                    null,
                    "Halted immediately"
                )
            );
    }
}
