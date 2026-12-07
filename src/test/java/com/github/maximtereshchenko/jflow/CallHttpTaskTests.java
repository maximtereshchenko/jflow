package com.github.maximtereshchenko.jflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

import com.fasterxml.jackson.core.JsonPointer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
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
    void givenArrayVariableInUriTemplate_thenFaultsWithExpressionError(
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
                """.formatted(httpBaseUrl),
                Map.of("items", List.of("a", "b"))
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
                    JsonPointer.compile("/do/0/callEcho/with/endpoint"),
                    "Invalid URI template",
                    """
                    Could not template URI '%s/echo/{items}' with input:
                    {
                      "items" : [ "a", "b" ]
                    }\
                    """.formatted(httpBaseUrl)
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "method",
                        "GET",
                        "url",
                        "/echo",
                        "headers",
                        Map.of(
                            "x-first",
                            "firstValue",
                            "x-second",
                            "secondValue"
                        ),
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
                new Execution(
                    Base64.getEncoder().encodeToString(
                        "body".getBytes(StandardCharsets.UTF_8)
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenNonSuccessStatus_thenWorkflowFaults(Workflows workflows)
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
                """.formatted(httpBaseUrl)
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/communication"
                    ),
                    500,
                    JsonPointer.compile("/do/0/failingCall"),
                    "Request failed",
                    "Request '%s/error get' failed with response '(get %s/error) 500'".formatted(
                        httpBaseUrl,
                        httpBaseUrl
                    )
                )
            );
    }

    @Test
    void givenObjectVariableInUriTemplate_thenFaultsWithExpressionError(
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
                """.formatted(httpBaseUrl),
                Map.of("payload", Map.of("nested", "value"))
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
                    JsonPointer.compile("/do/0/callEcho/with/endpoint"),
                    "Invalid URI template",
                    """
                    Could not template URI '%s/echo/{payload}' with input:
                    {
                      "payload" : {
                        "nested" : "value"
                      }
                    }\
                    """.formatted(httpBaseUrl)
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
    void givenRedirectFalse_thenRedirectFaultsWorkflow(Workflows workflows)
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/communication"
                    ),
                    500,
                    JsonPointer.compile("/do/0/redirectCall"),
                    "Request failed",
                    "Request '%s/redirect get' failed with response '(get %s/redirect) 302'".formatted(
                        httpBaseUrl,
                        httpBaseUrl
                    )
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
    void givenUnreachableEndpoint_thenThrowsCommunicationError(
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
                          "endpoint": "https://unreachanble.com"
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/communication"
                    ),
                    500,
                    JsonPointer.compile("/do/0/callEcho"),
                    "Connection failed",
                    "Request 'https://unreachanble.com get' failed"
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
        )
            .succeedsWithin(Duration.ofSeconds(10))
            .isEqualTo(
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
}
