package com.github.maximtereshchenko.jflow.specifications;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.type;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import com.fasterxml.jackson.core.JsonPointer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.junit5.WireMockRuntimeInfo;
import com.github.tomakehurst.wiremock.junit5.WireMockTest;
import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.semver4j.Semver;

@ExtendWith(JFlowExtension.class)
final class CallHttpTaskTests {

    private static List<Arguments> algorithms() {
        return List.of(
            arguments(
                List.of(
                    "MD5-sess",
                    "MD5",
                    "SHA-256-sess",
                    "SHA-256",
                    "SHA-512-256-sess",
                    "SHA-512-256"
                ),
                "SHA-512-256",
                "fd20fe11c7ffeaf69766f4f171d8fb1d3114c9565aa98c53ceddf4a27f11fb50"
            ),
            arguments(
                List.of("MD5-sess", "MD5", "SHA-256-sess", "SHA-256", "SHA-512-256-sess"),
                "SHA-512-256-sess",
                "f45068dd5d6fc2858a2ddfa0b49b4476304e48363a83d9d6112f1ae3f0078c5f"
            ),
            arguments(
                List.of("MD5-sess", "MD5", "SHA-256-sess", "SHA-256"),
                "SHA-256",
                "a13fecff0058798326d43bd0d5f2579373b2e216384eb286aa0e8e4f25711194"
            ),
            arguments(
                List.of("MD5-sess", "MD5", "SHA-256-sess"),
                "SHA-256-sess",
                "eae0b83927f4ab9a8d992e0314ebe2e0b9fb4ff09463a900a3f93f655c258b33"
            ),
            arguments(List.of("MD5-sess", "MD5"), "MD5", "fc21850fcc7fd82a99d1b02ab7c165f1"),
            arguments(List.of("MD5-sess"), "MD5-sess", "edcd3d60972ac04a95a7007802f1eba3")
        );
    }

    @RegisterExtension
    private final WireMockExtension wireMockExtension = WireMockExtension.newInstance()
        .options(
            WireMockConfiguration.wireMockConfig().dynamicPort().extensionScanningEnabled(true)
        )
        .build();

    @Test
    void givenArrayVariableInUriTemplate_thenFaultsWithExpressionError(Workflows workflows)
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "https://example.com/{items}"
                    }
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
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
                    JsonPointer.compile("/do/0/callHttp"),
                    "Invalid URI template",
                    """
                    Could not template URI 'https://example.com/{items}' with input:
                    {
                      "items" : [ "a", "b" ]
                    }\
                    """
                )
            );
    }

    @Test
    void givenBasicAuthenticationFromSecret_thenRequestAuthenticated(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(get("/auth/basic").withBasicAuth("username", "password"));
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "secrets": [
                  "basicAuthSecret"
                ]
              },
              "do": [
                {
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/basic",
                        "authentication": {
                          "basic": {
                            "use": "basicAuthSecret"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        workflows.addSecret(
            "basicAuthSecret",
            """
            {
              "username": "username",
              "password": "password"
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenBearerAuthenticationFromSecret_thenRequestAuthenticated(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(
            get("/auth/bearer").withHeader("Authorization", equalTo("Bearer secret-token"))
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "secrets": [
                  "bearerAuthSecret"
                ]
              },
              "do": [
                {
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/bearer",
                        "authentication": {
                          "bearer": {
                            "use": "bearerAuthSecret"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        workflows.addSecret(
            "bearerAuthSecret",
            """
            {
              "token": "secret-token"
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenBody_thenBodySent(Workflows workflows) throws IOException {
        wireMockExtension.stubFor(
            post("/body").withRequestBody(
                equalToJson(
                    """
                    {
                      "orderId": "ord-99",
                      "items": [1, 2, 3]
                    }
                    """
                )
            )
        );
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
                  "postPayload": {
                    "call": "http",
                    "with": {
                      "method": "post",
                      "endpoint": {
                        "uri": "%s/body"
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
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("orderId", "ord-99")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenClientSecretBasic_thenAccessesProtectedEndpoint(Workflows workflows)
        throws Exception {
        wireMockExtension.stubFor(
            post("/oauth2/token")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withBasicAuth("client%3Aid", "p%40ss%3Aword")
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader("Authorization", equalTo("Bearer access-token-123"))
        );
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "authority": "%s",
                            "grant": "client_credentials",
                            "client": {
                              "id": "client:id",
                              "secret": "p@ss:word",
                              "authentication": "client_secret_basic"
                            }
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenClientSecretJwtWithClientAssertion_thenAccessesProtectedEndpoint(Workflows workflows)
        throws Exception {
        wireMockExtension.stubFor(
            post("/oauth2/token")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .withFormParam(
                    "client_assertion_type",
                    equalTo("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
                )
                .withFormParam("client_assertion", equalTo("explicit assertion"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader("Authorization", equalTo("Bearer access-token-123"))
        );
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "authority": "%s",
                            "grant": "client_credentials",
                            "client": {
                              "id": "workflow-runtime",
                              "assertion": "explicit assertion",
                              "authentication": "client_secret_jwt"
                            }
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenClientSecretPost_thenAccessesProtectedEndpoint(Workflows workflows) throws Exception {
        wireMockExtension.stubFor(
            post("/oauth2/token")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .withFormParam("client_secret", equalTo("secret-123"))
                .withFormParam("scope", equalTo("read api"))
                .withFormParam("audience", havingExactly(equalTo("runtime"), equalTo("orders")))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader("Authorization", equalTo("Bearer access-token-123"))
        );
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "authority": "%s",
                            "grant": "client_credentials",
                            "client": {
                              "id": "workflow-runtime",
                              "secret": "secret-123",
                              "authentication": "client_secret_post"
                            },
                            "scopes": ["api", "api", "read"],
                            "audiences": ["runtime", "orders"]
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenCustomOAuth2Endpoints_thenRequestAuthenticated(Workflows workflows) throws Exception {
        wireMockExtension.stubFor(
            post("/token-request")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withFormParam(
                    "client_assertion_type",
                    equalTo("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
                )
                .withFormParam("client_assertion", equalTo("jwt token stub"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            post("/token-introspection")
                .withFormParam(
                    "client_assertion_type",
                    equalTo("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
                )
                .withFormParam("client_assertion", equalTo("jwt token stub"))
                .withFormParam("token", equalTo("access-token-123"))
                .withFormParam("token_type_hint", equalTo("access_token"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "active": true,
                          "iss": "https://example.com"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader("Authorization", equalTo("Bearer access-token-123"))
        );
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "authority": "%s",
                            "endpoints": {
                              "token": "/token-request",
                              "introspection": "/token-introspection"
                            },
                            "grant": "client_credentials",
                            "client": {
                              "assertion": "jwt token stub",
                              "authentication": "private_key_jwt"
                            },
                            "issuers": [
                              "https://example.com"
                            ]
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenDigestAuthenticationFromSecret_thenRequestAuthenticated(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(
            get("/auth/digest").willReturn(
                aResponse()
                    .withStatus(401)
                    .withHeader(
                        "WWW-Authenticate",
                        """
                        Digest realm="realm", qop=auth, algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093"\
                        """
                    )
            )
        );
        wireMockExtension.stubFor(
            get("/auth/digest").withHeader(
                "Authorization",
                equalTo(
                    """
                    Digest username="username", realm="realm", uri="/auth/digest", algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", nc=00000001, cnonce="60b420bb3851d9d4", qop=auth, response="fc21850fcc7fd82a99d1b02ab7c165f1", userhash=false\
                    """
                )
            )
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "secrets": [
                  "digestAuthSecret"
                ]
              },
              "do": [
                {
                  "callDigest": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/digest",
                        "authentication": {
                          "digest": {
                            "use": "digestAuthSecret"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        workflows.addSecret(
            "digestAuthSecret",
            """
            {
              "username": "username",
              "password": "password"
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenEndpointConfigurationWithExpressionUri_thenUrlEvaluated(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(get("/endpoint"));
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "${ .url + \\"/endpoint\\" }"
                      }
                    }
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
                Map.of("url", wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenEndpointExpressionString_thenUrlEvaluated(Workflows workflows) throws IOException {
        wireMockExtension.stubFor(get("/endpoint"));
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "${ .url + \\"/endpoint\\" }"
                    }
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
                Map.of("url", wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenHeadersExpression_thenHeadersEvaluated(Workflows workflows) throws IOException {
        wireMockExtension.stubFor(
            get("/headers")
                .withHeader("x-first", equalTo("firstValue"))
                .withHeader("x-second", equalTo("secondValue"))
        );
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/headers",
                      "headers": "${ { \\"x-first\\": .first, \\"x-second\\": .second } }"
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("first", "firstValue", "second", "secondValue")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenHeadersObject_thenHeadersEvaluated(Workflows workflows) throws IOException {
        wireMockExtension.stubFor(
            get("/headers").withHeader("x-custom-header", equalTo("abc-123"))
        );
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/headers",
                      "headers": {
                        "x-custom-header": "${ .headerValue }"
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("headerValue", "abc-123")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenInactiveToken_thenFaultsWithAuthenticationError(Workflows workflows)
        throws Exception {
        wireMockExtension.stubFor(
            post("/oauth2/token")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withBasicAuth("client%3Aid", "p%40ss%3Aword")
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            post("/oauth2/introspect")
                .withBasicAuth("client%3Aid", "p%40ss%3Aword")
                .withFormParam("token", equalTo("access-token-123"))
                .withFormParam("token_type_hint", equalTo("access_token"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "active": false,
                          "iss": "https://example.com"
                        }
                        """
                    )
                )
        );
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "authority": "%s",
                            "grant": "client_credentials",
                            "client": {
                              "id": "client:id",
                              "secret": "p@ss:word",
                              "authentication": "client_secret_basic"
                            },
                            "issuers": [
                              "https://example.com"
                            ]
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/authentication"
                    ),
                    401,
                    JsonPointer.compile("/do/0/callResource"),
                    "Authentication failed",
                    "Authority issued inactive token"
                )
            );
    }

    @Test
    void givenInlinedBasicAuthenticationPolicy_thenRequestAuthenticated(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(get("/auth/basic").withBasicAuth("username", "password"));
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/basic",
                        "authentication": {
                          "basic": {
                            "username": "username",
                            "password": "password"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenInlinedBearerAuthenticationPolicy_thenRequestAuthenticated(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(
            get("/auth/bearer").withHeader("Authorization", equalTo("Bearer token"))
        );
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/bearer",
                        "authentication": {
                          "bearer": {
                            "token": "token"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @ParameterizedTest
    @MethodSource("algorithms")
    void givenInlinedDigestAuthenticationPolicy_thenRequestAuthenticated(
        List<String> algorithms,
        String expectedAlgorithm,
        String expectedResponse,
        Workflows workflows
    ) throws IOException {
        var headers = algorithms
            .stream()
            .map(
                """
                Digest realm="realm", qop=auth, algorithm=%s, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093"\
                """::formatted
            )
            .collect(Collectors.toList());
        Collections.shuffle(headers);
        wireMockExtension.stubFor(
            get("/auth/digest").willReturn(
                aResponse()
                    .withStatus(401)
                    .withHeader("WWW-Authenticate", headers.toArray(String[]::new))
            )
        );
        wireMockExtension.stubFor(
            get("/auth/digest").withHeader(
                "Authorization",
                equalTo(
                    """
                    Digest username="username", realm="realm", uri="/auth/digest", algorithm=%s, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", nc=00000001, cnonce="60b420bb3851d9d4", qop=auth, response="%s", userhash=false\
                    """.formatted(expectedAlgorithm, expectedResponse)
                )
            )
        );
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
                  "callDigest": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/digest",
                        "authentication": {
                          "digest": {
                            "username": "username",
                            "password": "password"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenInlinedDigestAuthenticationPolicyAndNoDigestChallenge_thenFaultsWithAuthenticationError(
        Workflows workflows
    ) throws IOException {
        wireMockExtension.stubFor(get("/auth/digest").willReturn(aResponse().withStatus(401)));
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
                  "callDigest": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/digest",
                        "authentication": {
                          "digest": {
                            "username": "username",
                            "password": "password"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/authentication"
                    ),
                    401,
                    JsonPointer.compile("/do/0/callDigest"),
                    "Authentication failed",
                    "Endpoint did not issue a Digest challenge"
                )
            );
    }

    @Test
    void givenInlinedDigestAuthenticationPolicyAndNonUnauthorizedResponse_thenFaultsWithAuthenticationError(
        Workflows workflows
    ) throws IOException {
        wireMockExtension.stubFor(get("/public"));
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
                  "callDigest": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/public",
                        "authentication": {
                          "digest": {
                            "username": "username",
                            "password": "password"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/authentication"
                    ),
                    401,
                    JsonPointer.compile("/do/0/callDigest"),
                    "Authentication failed",
                    "Endpoint did not issue a Digest challenge"
                )
            );
    }

    @Test
    void givenInlinedDigestAuthenticationPolicyAndUnreachableEndpoint_thenFaultsWithAuthenticationError(
        Workflows workflows
    ) throws IOException {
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
                  "callDigest": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "https://unreachable.com",
                        "authentication": {
                          "digest": {
                            "username": "username",
                            "password": "password"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/authentication"
                    ),
                    401,
                    JsonPointer.compile("/do/0/callDigest"),
                    "Authentication failed",
                    "Request 'https://unreachable.com get' failed"
                )
            );
    }

    @Test
    void givenInlinedDigestAuthenticationPolicyWithAuthIntQop_thenRequestAuthenticated(
        Workflows workflows
    ) throws IOException {
        wireMockExtension.stubFor(
            get("/auth/digest").willReturn(
                aResponse()
                    .withStatus(401)
                    .withHeader(
                        "WWW-Authenticate",
                        """
                        Digest realm="realm", qop=auth-int, algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093"\
                        """
                    )
            )
        );
        wireMockExtension.stubFor(
            get("/auth/digest").withHeader(
                "Authorization",
                equalTo(
                    """
                    Digest username="username", realm="realm", uri="/auth/digest", algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", nc=00000001, cnonce="60b420bb3851d9d4", qop=auth-int, response="20d01fa7be4e629a6421a2541c271bba", userhash=false\
                    """
                )
            )
        );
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
                  "callDigest": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/digest",
                        "authentication": {
                          "digest": {
                            "username": "username",
                            "password": "password"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenInlinedDigestAuthenticationPolicyWithoutOpaque_thenRequestAuthenticated(
        Workflows workflows
    ) throws IOException {
        wireMockExtension.stubFor(
            get("/auth/digest").willReturn(
                aResponse()
                    .withStatus(401)
                    .withHeader(
                        "WWW-Authenticate",
                        """
                        Digest realm="realm", qop=auth, algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", userhash=false\
                        """
                    )
            )
        );
        wireMockExtension.stubFor(
            get("/auth/digest").withHeader(
                "Authorization",
                equalTo(
                    """
                    Digest username="username", realm="realm", uri="/auth/digest", algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", nc=00000001, cnonce="60b420bb3851d9d4", qop=auth, response="fc21850fcc7fd82a99d1b02ab7c165f1", userhash=false\
                    """
                )
            )
        );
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
                  "callDigest": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/digest",
                        "authentication": {
                          "digest": {
                            "username": "username",
                            "password": "password"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenInlinedDigestAuthenticationPolicyWithoutQop_thenRequestAuthenticated(
        Workflows workflows
    ) throws IOException {
        wireMockExtension.stubFor(
            get("/auth/digest").willReturn(
                aResponse()
                    .withStatus(401)
                    .withHeader(
                        "WWW-Authenticate",
                        """
                        Digest realm="realm", algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093"\
                        """
                    )
            )
        );
        wireMockExtension.stubFor(
            get("/auth/digest").withHeader(
                "Authorization",
                equalTo(
                    """
                    Digest username="username", realm="realm", uri="/auth/digest", algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", response="9802ba6dc4b43b1d62d7dac6ab8695b9", userhash=false\
                    """
                )
            )
        );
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
                  "callDigest": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/digest",
                        "authentication": {
                          "digest": {
                            "username": "username",
                            "password": "password"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenInlinedDigestAuthenticationPolicyWithoutUserhash_thenRequestAuthenticated(
        Workflows workflows
    ) throws IOException {
        wireMockExtension.stubFor(
            get("/auth/digest").willReturn(
                aResponse()
                    .withStatus(401)
                    .withHeader(
                        "WWW-Authenticate",
                        """
                        Digest realm="realm", qop=auth, algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", opaque="opaque"\
                        """
                    )
            )
        );
        wireMockExtension.stubFor(
            get("/auth/digest").withHeader(
                "Authorization",
                equalTo(
                    """
                    Digest username="username", realm="realm", uri="/auth/digest", algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", nc=00000001, cnonce="60b420bb3851d9d4", qop=auth, response="fc21850fcc7fd82a99d1b02ab7c165f1", opaque="opaque", userhash=false\
                    """
                )
            )
        );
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
                  "callDigest": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/digest",
                        "authentication": {
                          "digest": {
                            "username": "username",
                            "password": "password"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenInlinedDigestAuthenticationPolicyWithRequestedUserhash_thenRequestAuthenticated(
        Workflows workflows
    ) throws IOException {
        wireMockExtension.stubFor(
            get("/auth/digest").willReturn(
                aResponse()
                    .withStatus(401)
                    .withHeader(
                        "WWW-Authenticate",
                        """
                        Digest realm="realm", qop=auth, algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", userhash=true\
                        """
                    )
            )
        );
        wireMockExtension.stubFor(
            get("/auth/digest").withHeader(
                "Authorization",
                equalTo(
                    """
                    Digest username="23d42d7ffbc0175cf11abe2d99aaf998", realm="realm", uri="/auth/digest", algorithm=MD5, nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", nc=00000001, cnonce="60b420bb3851d9d4", qop=auth, response="fc21850fcc7fd82a99d1b02ab7c165f1", userhash=true\
                    """
                )
            )
        );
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
                  "callDigest": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/digest",
                        "authentication": {
                          "digest": {
                            "username": "username",
                            "password": "password"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenIssuerMismatch_thenFaultsWithAuthenticationError(Workflows workflows)
        throws Exception {
        wireMockExtension.stubFor(
            post("/oauth2/token")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .withFormParam("client_secret", equalTo("secret-123"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            post("/oauth2/introspect")
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .withFormParam("client_secret", equalTo("secret-123"))
                .withFormParam("token", equalTo("access-token-123"))
                .withFormParam("token_type_hint", equalTo("access_token"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "active": true,
                          "iss": "https://wrong.example.com"
                        }
                        """
                    )
                )
        );
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "authority": "%s",
                            "grant": "client_credentials",
                            "client": {
                              "id": "workflow-runtime",
                              "secret": "secret-123"
                            },
                            "issuers": [
                              "https://first.example.com",
                              "https://second.example.com"
                            ]
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/authentication"
                    ),
                    401,
                    JsonPointer.compile("/do/0/callResource"),
                    "Authentication failed",
                    "Issuer 'https://wrong.example.com' is not in " +
                        "[https://first.example.com, https://second.example.com]"
                )
            );
    }

    @Test
    void givenMatchingIssuer_thenRequestAuthenticated(Workflows workflows) throws Exception {
        wireMockExtension.stubFor(
            post("/oauth2/token")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .withFormParam(
                    "client_assertion_type",
                    equalTo("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
                )
                .withFormParam("client_assertion", equalTo("explicit assertion"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            post("/oauth2/introspect")
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .withFormParam(
                    "client_assertion_type",
                    equalTo("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
                )
                .withFormParam("client_assertion", equalTo("explicit assertion"))
                .withFormParam("token", equalTo("access-token-123"))
                .withFormParam("token_type_hint", equalTo("access_token"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "active": true,
                          "iss": "https://second.example.com"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader("Authorization", equalTo("Bearer access-token-123"))
        );
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "authority": "%s",
                            "grant": "client_credentials",
                            "client": {
                              "id": "workflow-runtime",
                              "assertion": "explicit assertion",
                              "authentication": "client_secret_jwt"
                            },
                            "issuers": [
                              "https://first.example.com",
                              "https://second.example.com"
                            ]
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenMissingUriTemplateVariable_thenSubstitutesEmptyString(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(get("/"));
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/{missing}"
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenNestedPropertyNameInUriTemplate_thenTreatsIdentifierVerbatim(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(get("/literal-dot-id"));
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/{pet.id}"
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("pet", Map.of("id", "nested-id"), "pet.id", "literal-dot-id")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenNonJsonResponse_thenBase64EncodedContent(Workflows workflows) throws IOException {
        wireMockExtension.stubFor(get("/text").willReturn(aResponse().withBody("body")));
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
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Base64.getEncoder().encodeToString("body".getBytes(StandardCharsets.UTF_8)),
                    List.of()
                )
            );
    }

    @Test
    void givenNonJsonResponseWithContentOutput_thenBase64EncodedContent(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(get("/text").willReturn(aResponse().withBody("body")));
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
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Base64.getEncoder().encodeToString("body".getBytes(StandardCharsets.UTF_8)),
                    List.of()
                )
            );
    }

    @Test
    void givenNonSuccessStatus_thenWorkflowFaults(Workflows workflows) throws IOException {
        wireMockExtension.stubFor(get("/error").willReturn(aResponse().withStatus(500)));
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
    void givenOAuth2AuthenticationFromSecret_thenRequestAuthenticated(Workflows workflows)
        throws IOException {
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
        wireMockExtension.stubFor(
            post("/oauth2/token")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .withFormParam("client_secret", equalTo("secret-123"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader("Authorization", equalTo("Bearer access-token-123"))
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "secrets": [
                  "oauth2AuthSecret"
                ]
              },
              "do": [
                {
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "use": "oauth2AuthSecret"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl)
        );
        workflows.addSecret(
            "oauth2AuthSecret",
            """
            {
                "authority": "%s",
                "grant": "client_credentials",
                "client": {
                  "id": "workflow-runtime",
                  "secret": "secret-123"
                }
              }
            }
            """.formatted(httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenOAuth2ErrorResponse_thenFaultsWithAuthenticationError(Workflows workflows)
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "https://example.com",
                        "authentication": {
                          "oauth2": {
                            "authority": "https://wrong",
                            "grant": "client_credentials",
                            "client": {
                              "id": "workflow-runtime",
                              "secret": "secret"
                            }
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/authentication"
                    ),
                    401,
                    JsonPointer.compile("/do/0/callResource"),
                    "Authentication failed",
                    "Request 'https://wrong/oauth2/token POST' failed"
                )
            );
    }

    @Test
    void givenObjectVariableInUriTemplate_thenFaultsWithExpressionError(Workflows workflows)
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "https://example.com/{payload}"
                    }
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
                Map.of("payload", Map.of("nested", "value"))
            )
        )
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
                    JsonPointer.compile("/do/0/callHttp"),
                    "Invalid URI template",
                    """
                    Could not template URI 'https://example.com/{payload}' with input:
                    {
                      "payload" : {
                        "nested" : "value"
                      }
                    }\
                    """
                )
            );
    }

    @Test
    void givenOidcAuthentication_thenAccessesProtectedEndpoint(Workflows workflows)
        throws Exception {
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
        wireMockExtension.stubFor(
            get("/.well-known/openid-configuration").willReturn(
                aResponse().withBody(
                    """
                    {
                      "token_endpoint": "%s/oidc/token",
                      "introspection_endpoint": "%s/oidc/introspect"
                    }
                    """.formatted(httpBaseUrl, httpBaseUrl)
                )
            )
        );
        wireMockExtension.stubFor(
            post("/oidc/token")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .withFormParam("client_secret", equalTo("secret-123"))
                .withFormParam("scope", equalTo("read api"))
                .withFormParam("audience", havingExactly(equalTo("runtime"), equalTo("orders")))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            post("/oidc/introspect")
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .withFormParam("client_secret", equalTo("secret-123"))
                .withFormParam("token", equalTo("access-token-123"))
                .withFormParam("token_type_hint", equalTo("access_token"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "active": true,
                          "iss": "https://example.com"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader("Authorization", equalTo("Bearer access-token-123"))
        );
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oidc": {
                            "authority": "%s",
                            "grant": "client_credentials",
                            "client": {
                              "id": "workflow-runtime",
                              "secret": "secret-123",
                              "authentication": "client_secret_post"
                            },
                            "scopes": ["api", "api", "read"],
                            "audiences": ["runtime", "orders"],
                            "issuers": [
                              "https://example.com"
                            ]
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenOidcAuthenticationFromSecret_thenRequestAuthenticated(Workflows workflows)
        throws IOException {
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
        wireMockExtension.stubFor(
            get("/.well-known/openid-configuration").willReturn(
                aResponse().withBody(
                    """
                    {
                      "token_endpoint": "%s/oidc/token"
                    }
                    """.formatted(httpBaseUrl)
                )
            )
        );
        wireMockExtension.stubFor(
            post("/oidc/token")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .withFormParam("client_secret", equalTo("secret-123"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "oidc-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader("Authorization", equalTo("Bearer oidc-token-123"))
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "secrets": [
                  "oidcAuthSecret"
                ]
              },
              "do": [
                {
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oidc": {
                            "use": "oidcAuthSecret"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl)
        );
        workflows.addSecret(
            "oidcAuthSecret",
            """
            {
                "authority": "%s",
                "grant": "client_credentials",
                "client": {
                  "id": "workflow-runtime",
                  "secret": "secret-123"
                }
              }
            }
            """.formatted(httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenOutputRaw_thenBase64EncodedContent(Workflows workflows) throws IOException {
        var body = """
        {
          "key": "value
        }
        """;
        wireMockExtension.stubFor(
            get("/endpoint").willReturn(
                aResponse().withHeader("Content-Type", "application/json").withBody(body)
            )
        );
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
                  "fetchRaw": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/endpoint",
                      "output": "raw"
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Base64.getEncoder().encodeToString(body.getBytes(StandardCharsets.UTF_8)),
                    List.of()
                )
            );
    }

    @Test
    void givenOutputResponse_thenReturnsStatusCodeHeadersAndContent(Workflows workflows)
        throws IOException {
        var id = wireMockExtension
            .stubFor(
                get("/endpoint")
                    .withHeader("key", equalTo("value"))
                    .willReturn(
                        aResponse().withHeader("Content-Type", "application/json").withBody("{}")
                    )
            )
            .getId();
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "fetchWithMetadata": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/endpoint",
                      "headers": {
                        "key": "value"
                      },
                      "output": "response"
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    Map.of(
                        "request",
                        Map.of(
                            "method",
                            "get",
                            "uri",
                            httpBaseUrl + "/endpoint",
                            "headers",
                            Map.of("key", "value")
                        ),
                        "statusCode",
                        200,
                        "headers",
                        Map.of(
                            "matched-stub-id",
                            id.toString(),
                            "content-type",
                            "application/json",
                            ":status",
                            "200"
                        ),
                        "content",
                        Map.of()
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenPasswordGrant_thenAccessesProtectedEndpoint(Workflows workflows) throws Exception {
        wireMockExtension.stubFor(
            post("/oauth2/token")
                .withFormParam("grant_type", equalTo("password"))
                .withFormParam("username", equalTo("alice"))
                .withFormParam("password", equalTo("pw"))
                .withFormParam("client_id", equalTo("workflow-runtime"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader("Authorization", equalTo("Bearer access-token-123"))
        );
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "authority": "%s",
                            "grant": "password",
                            "client": {
                              "id": "workflow-runtime",
                              "authentication": "none"
                            },
                            "username": "alice",
                            "password": "pw"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenPrivateKeyJwt_thenAccessesProtectedEndpoint(Workflows workflows) throws Exception {
        wireMockExtension.stubFor(
            post("/oauth2/token")
                .withFormParam("grant_type", equalTo("client_credentials"))
                .withFormParam(
                    "client_assertion_type",
                    equalTo("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
                )
                .withFormParam("client_assertion", equalTo("jwt token stub"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader("Authorization", equalTo("Bearer access-token-123"))
        );
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "authority": "%s",
                            "grant": "client_credentials",
                            "client": {
                              "assertion": "jwt token stub",
                              "authentication": "private_key_jwt"
                            }
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenQueryExpression_thenUrlContainsQuery(Workflows workflows) throws IOException {
        wireMockExtension.stubFor(
            get(urlPathEqualTo("/query"))
                .withQueryParam("filter", equalTo("active"))
                .withQueryParam("page", equalTo("2"))
                .withQueryParam("search", equalTo("first second"))
        );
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/query",
                      "query": "${ .query }"
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("query", "filter=active&page=2&search=first+second")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenQueryParameters_thenUrlContainsQuery(Workflows workflows) throws IOException {
        wireMockExtension.stubFor(
            get(urlPathEqualTo("/query"))
                .withQueryParam("filter", equalTo("active"))
                .withQueryParam("page", equalTo("2"))
                .withQueryParam("search", equalTo("first second"))
        );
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/query",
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
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("filter", "active")
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenRedirectFalse_thenRedirectFaultsWorkflow(Workflows workflows) throws IOException {
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
        wireMockExtension.stubFor(
            get("/redirect").willReturn(
                aResponse().withStatus(302).withHeader("Location", httpBaseUrl)
            )
        );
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
                  "redirectCall": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/redirect",
                      "redirect": false
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
    void givenRedirectTrue_thenRequestRedirected(Workflows workflows) throws IOException {
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
        wireMockExtension.stubFor(
            get("/redirect").willReturn(
                aResponse()
                    .withStatus(302)
                    .withHeader("Location", httpBaseUrl + "/target")
            )
        );
        wireMockExtension.stubFor(get("/target"));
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
                  "redirectCall": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/redirect",
                      "redirect": true
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenReferencedBasicAuthenticationPolicy_thenRequestAuthenticated(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(get("/auth/basic").withBasicAuth("username", "password"));
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "authentications": {
                  "basicAuth": {
                    "basic": {
                      "username": "username",
                      "password": "password"
                    }
                  }
                }
              },
              "do": [
                {
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/auth/basic",
                        "authentication": {
                          "use": "basicAuth"
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenSecretWithInvalidShapeForOAuth2Policy_thenFaultsWithConfigurationError(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "workflow",
                "version": "1.0.0"
              },
              "use": {
                "secrets": [
                  "myOauth"
                ]
              },
              "do": [
                {
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "use": "myOauth"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        workflows.addSecret(
            "myOauth",
            """
            "not-an-oauth2-policy-object"
            """
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/configuration"
                    ),
                    400,
                    JsonPointer.compile("/do/0/callResource"),
                    "Invalid secret for authentication policy",
                    "Secret 'myOauth' cannot be used as an 'oauth2' policy"
                )
            );
    }

    @Test
    void givenTokenExchangeWithoutClientAuth_thenAccessesProtectedEndpoint(Workflows workflows)
        throws Exception {
        wireMockExtension.stubFor(
            post("/oauth2/token")
                .withFormParam(
                    "grant_type",
                    equalTo("urn:ietf:params:oauth:grant-type:token-exchange")
                )
                .withFormParam("subject_token", equalTo("subj-tok"))
                .withFormParam(
                    "subject_token_type",
                    equalTo("urn:ietf:params:oauth:token-type:access_token")
                )
                .withFormParam("actor_token", equalTo("act-tok"))
                .withFormParam("actor_token_type", equalTo("urn:ietf:params:oauth:token-type:jwt"))
                .willReturn(
                    aResponse().withBody(
                        """
                        {
                          "access_token": "exchanged-access-token-123",
                          "token_type": "Bearer"
                        }
                        """
                    )
                )
        );
        wireMockExtension.stubFor(
            get("/resource").withHeader(
                "Authorization",
                equalTo("Bearer exchanged-access-token-123")
            )
        );
        var httpBaseUrl = wireMockExtension.getRuntimeInfo().getHttpBaseUrl();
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
                  "callResource": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/resource",
                        "authentication": {
                          "oauth2": {
                            "authority": "%s",
                            "grant": "urn:ietf:params:oauth:grant-type:token-exchange",
                            "client": {
                              "authentication": "none"
                            },
                            "subject": {
                              "token": "subj-tok",
                              "type": "urn:ietf:params:oauth:token-type:access_token"
                            },
                            "actor": {
                              "token": "act-tok",
                              "type": "urn:ietf:params:oauth:token-type:jwt"
                            }
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(httpBaseUrl, httpBaseUrl)
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenUnreachableEndpoint_thenThrowsCommunicationError(Workflows workflows)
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
                  "callHttp": {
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
        );
        assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
            .completesExceptionallyWithin(Duration.ofSeconds(3))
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
                    JsonPointer.compile("/do/0/callHttp"),
                    "Connection failed",
                    "Request 'https://unreachanble.com get' failed"
                )
            );
    }

    @Test
    void givenUriTemplateVariables_thenUrlEvaluated(Workflows workflows) throws IOException {
        wireMockExtension.stubFor(get("/orders/7/true"));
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": "%s/{segment}/{count}/{active}"
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("segment", "orders", "count", 7, "active", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Test
    void givenUriTemplateVariablesInEndpointUri_thenUrlEvaluated(Workflows workflows)
        throws IOException {
        wireMockExtension.stubFor(get("/orders/7/true"));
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
                  "callHttp": {
                    "call": "http",
                    "with": {
                      "method": "get",
                      "endpoint": {
                        "uri": "%s/{segment}/{count}/{active}"
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(wireMockExtension.getRuntimeInfo().getHttpBaseUrl())
        );
        assertThat(
            workflows.execution(
                "namespace",
                "workflow",
                Semver.create(1, 0, 0),
                Map.of("segment", "orders", "count", 7, "active", true)
            )
        )
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution("", List.of()));
    }

    @Nested
    @WireMockTest(httpPort = 12345)
    class FixedWireMockPort {

        @Test
        void givenClientSecretJwt_thenAccessesProtectedEndpoint(
            WireMockRuntimeInfo wireMockRuntimeInfo,
            Workflows workflows
        ) throws Exception {
            stubFor(
                post("/oauth2/token")
                    .withFormParam("grant_type", equalTo("client_credentials"))
                    .withFormParam("client_id", equalTo("workflow-runtime"))
                    .withFormParam(
                        "client_assertion_type",
                        equalTo("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
                    )
                    .withFormParam(
                        "client_assertion",
                        equalTo(
                            """
                            eyJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJ3b3JrZmxvdy1ydW50aW1lIiwic3ViIjoid29ya2Zsb3ctcnVudGltZSIsImF1ZCI6Imh0dHA6Ly9sb2NhbGhvc3Q6MTIzNDUvb2F1dGgyL3Rva2VuIiwiZXhwIjoxNTc3ODM2ODYwLCJpYXQiOjE1Nzc4MzY4MDAsImp0aSI6ImJiMjBiNDVmLWQ0ZDktNDEzOC1iZDkzLWNiNzk5YjM5NzBiZSJ9._kb9X3-90QjZPVXO7gRxASp1wbHvnSNNUG1SSEasZs8\
                            """
                        )
                    )
                    .willReturn(
                        aResponse().withBody(
                            """
                            {
                              "access_token": "access-token-123",
                              "token_type": "Bearer"
                            }
                            """
                        )
                    )
            );
            stubFor(
                get("/resource").withHeader("Authorization", equalTo("Bearer access-token-123"))
            );
            var httpBaseUrl = wireMockRuntimeInfo.getHttpBaseUrl();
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
                      "callResource": {
                        "call": "http",
                        "with": {
                          "method": "get",
                          "endpoint": {
                            "uri": "%s/resource",
                            "authentication": {
                              "oauth2": {
                                "authority": "%s",
                                "grant": "client_credentials",
                                "client": {
                                  "id": "workflow-runtime",
                                  "secret": "at-least-256-bits-secret-required-for-signing",
                                  "authentication": "client_secret_jwt"
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                  ]
                }
                """.formatted(httpBaseUrl, httpBaseUrl)
            );
            assertThat(workflows.execution("namespace", "workflow", Semver.create(1, 0, 0)))
                .succeedsWithin(Duration.ofSeconds(3))
                .isEqualTo(new Execution("", List.of()));
        }
    }
}
