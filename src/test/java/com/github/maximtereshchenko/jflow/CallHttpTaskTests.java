package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;

@ExtendWith(JFlowExtension.class)
final class CallHttpTaskTests {

    @RegisterExtension
    private final WireMockExtension wireMockExtension =
        WireMockExtension.newInstance()
            .options(
                WireMockConfiguration.wireMockConfig()
                    .dynamicPort()
                    .extensionScanningEnabled(true)
            )
            .build();

    @Test
    void givenQueryParameters_thenUrlEchoed(Workflows workflows)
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo",
                          "query": {
                            "filter": "${ .filter }",
                            "page": "2",
                            "search": "first second"
                          }
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of("filter", "active")
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo?filter=active&page=2&search=first+second",
                    "headers",
                    Map.of(),
                    "body",
                    ""
                ),
                List.of()
            )
        );
    }

    @Test
    void givenQueryExpression_thenUrlEchoed(Workflows workflows)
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo",
                          "query": "${ .query }"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of("query", "filter=active&page=2&search=first+second")
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo?filter=active&page=2&search=first+second",
                    "headers",
                    Map.of(),
                    "body",
                    ""
                ),
                List.of()
            )
        );
    }

    @Test
    void givenHeadersObject_thenHeadersEchoed(Workflows workflows)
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo",
                          "headers": {
                            "x-custom-header": "${ .headerValue }"
                          }
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of("headerValue", "abc-123")
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo",
                    "headers",
                    Map.of("x-custom-header", "abc-123"),
                    "body",
                    ""
                ),
                List.of()
            )
        );
    }

    @Test
    void givenHeadersExpression_thenHeadersEchoed(Workflows workflows)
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo",
                          "headers": "${ { \\"x-first\\": .first, \\"x-second\\": .second } }"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of("first", "firstValue", "second", "secondValue")
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo",
                    "headers",
                    Map.of("x-first", "firstValue", "x-second", "secondValue"),
                    "body",
                    ""
                ),
                List.of()
            )
        );
    }

    @Test
    void givenBody_thenBodyEchoed(Workflows workflows) throws IOException {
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
                      "postPayload": {
                        "call": "http",
                        "with": {
                          "method": "post",
                          "endpoint": {
                            "uri": "%s/echo"
                          },
                          "body": {
                            "orderId": "${ .orderId }",
                            "items": [1, 2, 3]
                          }
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of("orderId", "ord-99")
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "POST",
                    "url",
                    "/echo",
                    "headers",
                    Map.of(),
                    "body",
                    """
                    {
                      "orderId" : "ord-99",
                      "items" : [ 1, 2, 3 ]
                    }\
                    """
                ),
                List.of()
            )
        );
    }

    @Test
    void givenOutputResponse_thenReturnsStatusCodeHeadersAndContent(
        Workflows workflows
    ) throws IOException {
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                      "fetchWithMetadata": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo",
                          "output": "response"
                        }
                      }
                    }
                  ]
                }
                """.formatted(httpBaseUrl)
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "request",
                    Map.of(
                        "method",
                        "get",
                        "uri",
                        httpBaseUrl + "/echo",
                        "headers",
                        Map.of()
                    ),
                    "statusCode",
                    200,
                    "headers",
                    Map.of(
                        "matched-stub-id",
                        "00000000-0000-0000-0000-000000000001",
                        "content-type",
                        "application/json; charset=utf-8",
                        ":status",
                        "200"
                    ),
                    "content",
                    Map.of(
                        "method",
                        "GET",
                        "url",
                        "/echo",
                        "headers",
                        Map.of(),
                        "body",
                        ""
                    )
                ),
                List.of()
            )
        );
    }

    @Test
    void givenOutputRaw_thenBase64EncodedContent(Workflows workflows)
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
                      "fetchRaw": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo",
                          "output": "raw"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                )
            )
        ).isEqualTo(
            new Execution(
                Base64.getEncoder().encodeToString(
                    """
                    {
                      "method" : "GET",
                      "url" : "/echo",
                      "headers" : { },
                      "body" : ""
                    }\
                    """.getBytes(StandardCharsets.UTF_8)
                ),
                List.of()
            )
        );
    }

    @Test
    void givenRedirectFalse_thenRedirectFaultsWorkflow(Workflows workflows) {
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                      "redirectCall": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/redirect",
                          "redirect": false,
                          "body": {
                            "url": "%s/echo"
                          }
                        }
                      }
                    }
                  ]
                }
                """.formatted(httpBaseUrl, httpBaseUrl)
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/communication"
                )
            );
    }

    @Test
    void givenRedirectTrue_thenRequestRedirected(Workflows workflows)
        throws IOException {
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                      "redirectCall": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/redirect",
                          "redirect": true,
                          "body": {
                            "url": "%s/echo"
                          }
                        }
                      }
                    }
                  ]
                }
                """.formatted(httpBaseUrl, httpBaseUrl)
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo",
                    "headers",
                    Map.of(),
                    "body",
                    """
                    {
                      "url" : "%s/echo"
                    }\
                    """.formatted(httpBaseUrl)
                ),
                List.of()
            )
        );
    }

    @Test
    void givenNonSuccessStatus_thenWorkflowFaults(Workflows workflows) {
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
                      "failingCall": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/error"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                )
            )
        )
            .isInstanceOf(WorkflowFailedException.class)
            .cause()
            .cause()
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/communication"
                )
            );
    }

    @Test
    void givenExpressions_thenExpressionsHaveArguments(Workflows workflows)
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
                      "contextCall": {
                        "call": "http",
                        "with": {
                          "method": "post",
                          "endpoint": {
                            "uri": "%s/echo"
                          },
                          "headers": {
                            "x-custom-header": "${ $task.name }"
                          },
                          "body": {
                            "hasContext": "${ $context.key == \\"value\\" }",
                            "hasInput": "${ ($input.key == \\"value\\") }",
                            "hasTaskName": "${ $task.name == \\"contextCall\\" }",
                            "hasTaskReference": "${ $task.reference == \\"/do/0/contextCall\\" }",
                            "hasTaskDefinition": "${ $task.definition.call == \\"http\\" }",
                            "hasTaskInput": "${ ($task.input.key == \\"value\\") }",
                            "hasTaskStartedAt": "${ ($task.startedAt.iso8601 | type == \\"string\\") and ($task.startedAt.epoch.seconds | type == \\"number\\") and ($task.startedAt.epoch.milliseconds | type == \\"number\\") }",
                            "hasWorkflowId": "${ $workflow.id | type == \\"string\\" }",
                            "hasWorkflowDefinition": "${ $workflow.definition.document.name == \\"workflow\\" }",
                            "hasWorkflowInput": "${ ($workflow.input.key == \\"value\\") and ($workflow.input.transformed == null) }",
                            "hasWorkflowStartedAt": "${ ($workflow.startedAt.iso8601 | type == \\"string\\") and ($workflow.startedAt.epoch.seconds | type == \\"number\\") and ($workflow.startedAt.epoch.milliseconds | type == \\"number\\") }"
                          }
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of("key", "value")
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "POST",
                    "url",
                    "/echo",
                    "headers",
                    Map.of("x-custom-header", "contextCall"),
                    "body",
                    """
                    {
                      "hasContext" : true,
                      "hasInput" : true,
                      "hasTaskName" : true,
                      "hasTaskReference" : true,
                      "hasTaskDefinition" : true,
                      "hasTaskInput" : true,
                      "hasTaskStartedAt" : true,
                      "hasWorkflowId" : true,
                      "hasWorkflowDefinition" : true,
                      "hasWorkflowInput" : true,
                      "hasWorkflowStartedAt" : true
                    }\
                    """
                ),
                List.of()
            )
        );
    }

    @Test
    void givenNonJsonResponse_thenBase64EncodedContent(Workflows workflows)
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
                      "fetchText": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/text"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                )
            )
        ).isEqualTo(
            new Execution(
                Base64.getEncoder().encodeToString(
                    "body".getBytes(StandardCharsets.UTF_8)
                ),
                List.of()
            )
        );
    }

    @Test
    void givenNonJsonResponseWithContentOutput_thenBase64EncodedContent(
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
                      "fetchBinary": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/text",
                          "output": "content"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                )
            )
        ).isEqualTo(
            new Execution(
                Base64.getEncoder().encodeToString(
                    "body".getBytes(StandardCharsets.UTF_8)
                ),
                List.of()
            )
        );
    }

    @Test
    void givenEndpointExpressionString_thenUrlEchoed(Workflows workflows)
        throws IOException {
        var baseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "${ .url }"
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of("url", baseUrl + "/echo")
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo",
                    "headers",
                    Map.of(),
                    "body",
                    ""
                ),
                List.of()
            )
        );
    }

    @Test
    void givenEndpointConfigurationWithExpressionUri_thenUrlEchoed(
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": {
                            "uri": "${ .url }"
                          }
                        }
                      }
                    }
                  ]
                }
                """,
                Map.of(
                    "url",
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl() +
                        "/echo"
                )
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo",
                    "headers",
                    Map.of(),
                    "body",
                    ""
                ),
                List.of()
            )
        );
    }

    @Test
    void givenUriTemplateVariables_thenUrlEchoed(Workflows workflows)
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo/{segment}/{count}/{active}"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of("segment", "orders", "count", 7, "active", true)
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo/orders/7/true",
                    "headers",
                    Map.of(),
                    "body",
                    ""
                ),
                List.of()
            )
        );
    }

    @Test
    void givenUriTemplateVariablesInEndpointUri_thenUrlEchoed(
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": {
                            "uri": "%s/echo/{segment}/{count}/{active}"
                          }
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of("segment", "orders", "count", 7, "active", true)
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo/orders/7/true",
                    "headers",
                    Map.of(),
                    "body",
                    ""
                ),
                List.of()
            )
        );
    }

    @Test
    void givenNestedPropertyNameInUriTemplate_thenTreatsIdentifierVerbatim(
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo/{pet.id}"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of(
                    "pet",
                    Map.of("id", "nested-id"),
                    "pet.id",
                    "literal-dot-id"
                )
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo/literal-dot-id",
                    "headers",
                    Map.of(),
                    "body",
                    ""
                ),
                List.of()
            )
        );
    }

    @Test
    void givenObjectVariableInUriTemplate_thenFaultsWithExpressionError(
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo/{payload}"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of("payload", Map.of("nested", "value"))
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
    void givenArrayVariableInUriTemplate_thenFaultsWithExpressionError(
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo/{items}"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of("items", List.of("a", "b"))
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
    void givenMissingUriTemplateVariable_thenSubstitutesEmptyString(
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "%s/echo/{missing}"
                        }
                      }
                    }
                  ]
                }
                """.formatted(
                    wireMockExtension.getRuntimeInfo().getHttpBaseUrl()
                ),
                Map.of()
            )
        ).isEqualTo(
            new Execution(
                Map.of(
                    "method",
                    "GET",
                    "url",
                    "/echo/",
                    "headers",
                    Map.of(),
                    "body",
                    ""
                ),
                List.of()
            )
        );
    }

    @Test
    void givenUnreachableEndpoint_thenThrowsCommunicationError(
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
                      "callEcho": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": "https://unreachanble.com"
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
            .isInstanceOfSatisfying(ApplicationFailure.class, failure ->
                assertThat(failure.getType()).isEqualTo(
                    "https://open-workflow-specification.org/spec/1.0.0/errors/communication"
                )
            );
    }
}
