package com.github.maximtereshchenko.jflow.specifications;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.list;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

import com.fasterxml.jackson.core.JsonPointer;
import io.temporal.client.WorkflowFailedException;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.semver4j.Semver;

@ExtendWith(JFlowExtension.class)
final class CloudEventTests {

    @Test
    void givenAllStrategyWithCorrelationProperty_thenDeliversOnlyMatchingEvents(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitFirst": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "1",
                          "source": "/orders/eu",
                          "type": "com.example.order.created.v1",
                          "time": "2000-01-02T03:04:05Z",
                          "subject": "order-created",
                          "datacontenttype": "application/json",
                          "dataschema": "/orders/schema",
                          "data": {
                            "orderId": "order-123",
                            "step": "created"
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitSecond": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "2",
                          "source": "/shipments/eu",
                          "type": "com.example.shipment.updated.v1",
                          "time": "2000-01-02T03:04:06Z",
                          "subject": "order-shipped",
                          "datacontenttype": "application/json",
                          "dataschema": "/shipments/schema",
                          "data": {
                            "orderId": "order-999",
                            "state": "shipped"
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitThird": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "3",
                          "source": "/shipments/eu",
                          "type": "com.example.shipment.updated.v1",
                          "time": "2000-01-02T03:04:07Z",
                          "subject": "order-shipped",
                          "datacontenttype": "application/json",
                          "dataschema": "/shipments/schema",
                          "data": {
                            "orderId": "order-123",
                            "state": "shipped"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEvents": {
                    "listen": {
                      "to": {
                        "all": [
                          {
                            "with": {
                              "type": "com.example.order.created.v1"
                            },
                            "correlate": {
                              "orderId": {
                                "from": "${ .data.orderId }"
                              }
                            }
                          },
                          {
                            "with": {
                              "type": "com.example.shipment.updated.v1"
                            },
                            "correlate": {
                              "orderId": {
                                "from": "${ .data.orderId }"
                              }
                            }
                          }
                        ]
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of("orderId", "order-123", "step", "created"),
                        Map.of("orderId", "order-123", "state", "shipped")
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenEmitWithDynamicSourceAndDataExpressions_thenEvaluatesBeforeEmitting(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitDynamic": {
                    "listen": {
                      "read": "envelope",
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.customer.updated.v1"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "publishCustomerUpdate": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "123",
                          "source": "${ .sourceUri }",
                          "type": "com.example.customer.updated.v1",
                          "time": "2000-01-02T03:04:05Z",
                          "datacontenttype": "application/json",
                          "data": {
                            "id": "${ .customer.id }",
                            "tier": "${ .customer.tier }"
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var input = Map.of(
            "sourceUri",
            "https://crm.example.com/customers",
            "customer",
            Map.of("id", "cust-77", "tier", "enterprise")
        );
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0), input);
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(input, List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of(
                            "specversion",
                            "1.0",
                            "id",
                            "123",
                            "source",
                            "https://crm.example.com/customers",
                            "type",
                            "com.example.customer.updated.v1",
                            "time",
                            "2000-01-02T03:04:05Z",
                            "datacontenttype",
                            "application/json",
                            "data",
                            Map.of("id", "cust-77", "tier", "enterprise")
                        )
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenEmitWithLiteralAndDynamicExtensionProperties_thenEmitsAndReadsInEnvelope(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEnvelope": {
                    "listen": {
                      "read": "envelope",
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.created.v1"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "publishOrder": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "ext-1",
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "time": "2000-01-02T03:04:05Z",
                          "datacontenttype": "application/json",
                          "tenantid": "${ .tenant }",
                          "region": "eu-central",
                          "data": {
                            "orderId": "ord-10"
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var input = Map.of("tenant", "acme-eu");
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0), input);
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(input, List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of(
                            "specversion",
                            "1.0",
                            "id",
                            "ext-1",
                            "source",
                            "/orders",
                            "type",
                            "com.example.order.created.v1",
                            "time",
                            "2000-01-02T03:04:05Z",
                            "datacontenttype",
                            "application/json",
                            "tenantid",
                            "acme-eu",
                            "region",
                            "eu-central",
                            "data",
                            Map.of("orderId", "ord-10")
                        )
                    ),
                    List.of()
                )
            );
    }

    @Test
    @SuppressWarnings("unchecked")
    void givenEmitWithMinimalEventProperties_thenFillsEnvelopeWithDefaultValues(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "listener-ns",
                "name": "listener-app",
                "version": "9.9.9"
              },
              "do": [
                {
                  "awaitDefaults": {
                    "listen": {
                      "read": "envelope",
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.defaults.applied.v1"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "acme",
                "name": "orders-service",
                "version": "1.2.3"
              },
              "do": [
                {
                  "emitMinimal": {
                    "emit": {
                      "event": {
                        "with": {
                          "type": "com.example.defaults.applied.v1"
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        var listener = workflows.execution("listener-ns", "listener-app", Semver.create(9, 9, 9));
        var emitter = workflows.execution("acme", "orders-service", Semver.create(1, 2, 3));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .extracting(Execution::output)
            .asInstanceOf(list(Map.class))
            .singleElement()
            .satisfies(
                cloudEventDescriptor ->
                    assertThat(cloudEventDescriptor)
                        .containsEntry("specversion", "1.0")
                        .containsEntry("source", "/acme/orders-service/1.2.3")
                        .containsEntry("datacontenttype", "application/json"),
                cloudEventDescriptor ->
                    assertThat(
                        UUID.fromString(cloudEventDescriptor.get("id").toString())
                    ).isNotNull(),
                cloudEventDescriptor ->
                    assertThat(cloudEventDescriptor).containsEntry("time", "2020-01-01T00:00:00Z")
            );
    }

    @Test
    void givenEventEmittedBeforeListenerRegisters_thenRetainedEventIsDelivered(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "publishBeforeListen": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/payments",
                          "type": "com.example.payment.settled.v1",
                          "subject": "pay-42",
                          "data": {
                            "paymentId": "pay-42",
                            "status": "settled"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitPayment": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.payment.settled.v1"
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
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(Map.of("paymentId", "pay-42", "status", "settled")),
                    List.of()
                )
            );
    }

    @Test
    void givenFilterWithCorrelationExpect_thenDeliversMatchingEvent(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitEvent": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "123",
                          "source": "/shipments/eu",
                          "type": "com.example.shipment.updated.v1",
                          "time": "2000-01-02T03:04:05Z",
                          "subject": "order-shipped",
                          "datacontenttype": "application/json",
                          "dataschema": "/shipments/schema",
                          "data": {
                            "orderId": "order-123",
                            "state": "shipped"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEvent": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.shipment.updated.v1"
                          },
                          "correlate": {
                            "id": {
                              "from": "${ .id }",
                              "expect": "123"
                            },
                            "source": {
                              "from": "${ .source }",
                              "expect": "/shipments/eu"
                            },
                            "type": {
                              "from": "${ .type }",
                              "expect": "com.example.shipment.updated.v1"
                            },
                            "time": {
                              "from": "${ .time }",
                              "expect": "2000-01-02T03:04:05Z"
                            },
                            "subject": {
                              "from": "${ .subject }",
                              "expect": "order-shipped"
                            },
                            "datacontenttype": {
                              "from": "${ .datacontenttype }",
                              "expect": "application/json"
                            },
                            "dataschema": {
                              "from": "${ .dataschema }",
                              "expect": "/shipments/schema"
                            },
                            "data.orderId": {
                              "from": "${ .data.orderId }",
                              "expect": "order-123"
                            },
                            "data.state": {
                              "from": "${ .data.state }",
                              "expect": "shipped"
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
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(Map.of("orderId", "order-123", "state", "shipped")),
                    List.of()
                )
            );
    }

    @Test
    void givenFilterWithCorrelationExpect_thenNotMatchingEventNotDelivered(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitEvent": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "123",
                          "source": "/shipments/eu",
                          "type": "com.example.shipment.updated.v1",
                          "time": "2000-01-02T03:04:05Z",
                          "subject": "order-shipped",
                          "datacontenttype": "application/json",
                          "dataschema": "/shipments/schema",
                          "data": {
                            "orderId": "order-123",
                            "state": "shipped"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEvent": {
                    "timeout": {
                      "after": {
                        "seconds": 2
                      }
                    },
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.shipment.updated.v1"
                          },
                          "correlate": {
                            "notMatching": {
                              "from": "${ .id }",
                              "expect": "wrong"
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
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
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
                    URI.create("https://open-workflow-specification.org/spec/1.0.0/errors/timeout"),
                    408,
                    JsonPointer.compile("/do/0/awaitEvent"),
                    "Operation timed out",
                    "Operation timed out after 'PT2S'"
                )
            );
    }

    @Test
    void givenFilterWithCorrelationOnExtensionProperty_thenDeliversMatchingEvent(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitEvent": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "123",
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "correlationid": "corr-55",
                          "data": { "orderId": "ord-55" }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEvent": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.created.v1"
                          },
                          "correlate": {
                            "correlationid": {
                              "from": "${ .correlationid }",
                              "expect": "corr-55"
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
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(List.of(Map.of("orderId", "ord-55")), List.of()));
    }

    @Test
    void givenFilterWithDataExpression_thenEvaluatesAgainstCloudEventData(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitPaidOrder": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.status.v1",
                            "data": "${ .status == \\"paid\\" }"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitPendingOrder": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.status.v1",
                          "data": {
                            "orderId": "ord-1",
                            "status": "pending"
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitPaidOrder": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.status.v1",
                          "data": {
                            "orderId": "ord-2",
                            "status": "paid"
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(List.of(Map.of("orderId", "ord-2", "status", "paid")), List.of())
            );
    }

    @Test
    void givenFilterWithDataschemaExpression_thenEvaluatesAgainstCloudEventDataschema(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitOrderV2": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.created.v1",
                            "dataschema": "${ . == \\"https://example.com/schemas/order.v2.json\\" }"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitV1Schema": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "dataschema": "https://example.com/schemas/order.v1.json",
                          "data": {
                            "orderId": "ord-1",
                            "version": 1
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitV2Schema": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "dataschema": "https://example.com/schemas/order.v2.json",
                          "data": {
                            "orderId": "ord-2",
                            "version": 2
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(List.of(Map.of("orderId", "ord-2", "version", 2)), List.of()));
    }

    @Test
    void givenFilterWithExactAttributes_thenDeliversMatchingEvent(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitEvent": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "123",
                          "source": "/shipments/eu",
                          "type": "com.example.shipment.updated.v1",
                          "time": "2000-01-02T03:04:05Z",
                          "subject": "order-shipped",
                          "datacontenttype": "application/json",
                          "dataschema": "/shipments/schema",
                          "data": {
                            "orderId": "order-123",
                            "state": "shipped"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEvent": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "id": "123",
                            "source": "/shipments/eu",
                            "type": "com.example.shipment.updated.v1",
                            "time": "2000-01-02T03:04:05Z",
                            "subject": "order-shipped",
                            "datacontenttype": "application/json",
                            "dataschema": "/shipments/schema",
                            "data": {
                              "orderId": "order-123",
                              "state": "shipped"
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
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(Map.of("orderId", "order-123", "state", "shipped")),
                    List.of()
                )
            );
    }

    @Test
    void givenFilterWithExactAttributes_thenNotMatchingEventNotDelivered(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitEvent": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "123",
                          "source": "/shipments/eu",
                          "type": "com.example.shipment.updated.v1",
                          "time": "2000-01-02T03:04:05Z",
                          "subject": "order-shipped",
                          "datacontenttype": "application/json",
                          "dataschema": "/shipments/schema",
                          "data": {
                            "orderId": "order-123",
                            "state": "shipped"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEvent": {
                    "timeout": {
                      "after": {
                        "seconds": 2
                      }
                    },
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "id": "wrong",
                            "type": "com.example.shipment.updated.v1"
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
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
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
                    URI.create("https://open-workflow-specification.org/spec/1.0.0/errors/timeout"),
                    408,
                    JsonPointer.compile("/do/0/awaitEvent"),
                    "Operation timed out",
                    "Operation timed out after 'PT2S'"
                )
            );
    }

    @Test
    void givenFilterWithExtensionBooleanExpression_thenDeliversOnlyMatchingEvent(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEuTenant": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.created.v1",
                            "tenantid": "${ . | startswith(\\"eu-\\") }"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitUs": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "tenantid": "us-1",
                          "data": { "orderId": "ord-us" }
                        }
                      }
                    }
                  }
                },
                {
                  "emitEu": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "tenantid": "eu-42",
                          "data": { "orderId": "ord-eu" }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(List.of(Map.of("orderId", "ord-eu")), List.of()));
    }

    @Test
    void givenFilterWithExtensionNonBooleanExpression_thenPerformsEqualsComparison(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitExactTenant": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.created.v1",
                            "tenantid": "${ $task.input }"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitNonMatch": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "tenantid": "other",
                          "data": { "orderId": "ord-1" }
                        }
                      }
                    }
                  }
                },
                {
                  "emitMatch": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "tenantid": "tenant-9",
                          "data": { "orderId": "ord-2" }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        var listener = workflows.execution(
            "namespace",
            "listener",
            Semver.create(1, 0, 0),
            "tenant-9"
        );
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(List.of(Map.of("orderId", "ord-2")), List.of()));
    }

    @Test
    void givenFilterWithNestedObjectsArraysAndPrimitives_thenMatchesEventPayloadContainingExpectedData(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitOrder": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.created.v1",
                            "data": {
                              "orderId": "ord-2",
                              "paid": true,
                              "count": 2,
                              "tags": ["vip", "express"],
                              "meta": {
                                "env": "prod"
                              }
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitMissingKey": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "data": {
                            "orderId": "ord-2",
                            "paid": true,
                            "count": 2,
                            "tags": ["vip", "express"]
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitArrayMismatch": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "data": {
                            "orderId": "ord-2",
                            "paid": true,
                            "count": 2,
                            "tags": ["vip"],
                            "meta": {
                              "env": "prod",
                              "region": "eu"
                            }
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitPrimitiveMismatch": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "data": {
                            "orderId": "ord-2",
                            "paid": false,
                            "count": 2,
                            "tags": ["vip", "express"],
                            "meta": {
                              "env": "prod",
                              "region": "eu"
                            }
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitMatchingSuperset": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "data": {
                            "orderId": "ord-2",
                            "paid": true,
                            "count": 2,
                            "tags": ["vip", "express"],
                            "meta": {
                              "env": "prod",
                              "region": "eu"
                            },
                            "currency": "EUR",
                            "total": 150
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of(
                            "orderId",
                            "ord-2",
                            "paid",
                            true,
                            "count",
                            2,
                            "tags",
                            List.of("vip", "express"),
                            "meta",
                            Map.of("env", "prod", "region", "eu"),
                            "currency",
                            "EUR",
                            "total",
                            150
                        )
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenFilterWithNonMatchingExtensionProperty_thenTimesOut(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitEvent": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "123",
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "tenantid": "tenant-a",
                          "data": { "orderId": "ord-1" }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEvent": {
                    "timeout": {
                      "after": { "seconds": 2 }
                    },
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.created.v1",
                            "tenantid": "tenant-b"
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
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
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
                    URI.create("https://open-workflow-specification.org/spec/1.0.0/errors/timeout"),
                    408,
                    JsonPointer.compile("/do/0/awaitEvent"),
                    "Operation timed out",
                    "Operation timed out after 'PT2S'"
                )
            );
    }

    @Test
    void givenFilterWithSourceExpression_thenEvaluatesAgainstCloudEventSource(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEuOrder": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.created.v1",
                            "source": "${ . == \\"/orders/eu\\" }"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitUsOrder": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders/us",
                          "type": "com.example.order.created.v1",
                          "data": {
                            "orderId": "ord-1",
                            "region": "us"
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitEuOrder": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders/eu",
                          "type": "com.example.order.created.v1",
                          "data": {
                            "orderId": "ord-2",
                            "region": "eu"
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(List.of(Map.of("orderId", "ord-2", "region", "eu")), List.of())
            );
    }

    @Test
    void givenForeachExportSchemaViolation_thenFaultsWithValidationError(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "validatedExportForeach": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.metric.v1"
                          }
                        }
                      }
                    },
                    "foreach": {
                      "export": {
                        "schema": {
                          "format": "json",
                          "document": {
                            "type": "object",
                            "required": [ "total" ],
                            "properties": {
                              "total": {
                                "type": "integer"
                              }
                            }
                          }
                        },
                        "as": {
                          "total": "invalid-total"
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitMetric": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/metrics",
                          "type": "com.example.metric.v1",
                          "data": {
                            "value": 1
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/validatedExportForeach"),
                    "Invalid value",
                    """
                    Context is not compliant with schema:
                    {
                      "total" : "invalid-total"
                    }
                    [/total: string found, integer expected]\
                    """
                )
            );
    }

    @Test
    void givenForeachOutputSchemaViolation_thenFaultsWithValidationError(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "validatedForeach": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.metric.v1"
                          }
                        }
                      }
                    },
                    "foreach": {
                      "output": {
                        "schema": {
                          "format": "json",
                          "document": {
                            "type": "object",
                            "required": [ "count" ],
                            "properties": {
                              "count": {
                                "type": "integer"
                              }
                            }
                          }
                        },
                        "as": {
                          "count": "not-an-integer"
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitMetric": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/metrics",
                          "type": "com.example.metric.v1",
                          "data": {
                            "value": 1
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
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
                        "https://open-workflow-specification.org/spec/1.0.0/errors/validation"
                    ),
                    400,
                    JsonPointer.compile("/do/0/validatedForeach"),
                    "Invalid value",
                    """
                    Output is not compliant with schema:
                    {
                      "count" : "not-an-integer"
                    }
                    [/count: string found, integer expected]\
                    """
                )
            );
    }

    @Test
    void givenForeachWithCustomItemAndIndexNames_thenExposesCustomVariablesInDoTasks(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "processOrders": {
                    "listen": {
                      "to": {
                        "all": [
                          {
                            "with": {
                              "type": "com.example.order.v1"
                            }
                          },
                          {
                            "with": {
                              "type": "com.example.order.v1"
                            }
                          }
                        ]
                      }
                    },
                    "foreach": {
                      "item": "orderEvent",
                      "at": "pos",
                      "do": [
                        {
                          "tagOrder": {
                            "set": {
                              "position": "${ $pos }",
                              "orderId": "${ $orderEvent.orderId }"
                            }
                          }
                        }
                      ]
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emit1": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.v1",
                          "data": {
                            "orderId": "ord-10"
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emit2": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.v1",
                          "data": {
                            "orderId": "ord-20"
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of("position", 0, "orderId", "ord-10"),
                        Map.of("position", 1, "orderId", "ord-20")
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenForeachWithDefaultItemAndIndex_thenExecutesTasksForEachConsumedEvent(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "processBatch": {
                    "listen": {
                      "to": {
                        "all": [
                          {
                            "with": {
                              "type": "com.example.item.v1"
                            }
                          },
                          {
                            "with": {
                              "type": "com.example.item.v1"
                            }
                          }
                        ]
                      }
                    },
                    "foreach": {
                      "do": [
                        {
                          "enrich": {
                            "set": {
                              "seq": "${ $index }",
                              "payload": "${ $item }"
                            }
                          }
                        }
                      ]
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitFirst": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/items",
                          "type": "com.example.item.v1",
                          "data": {
                            "id": "a"
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitSecond": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/items",
                          "type": "com.example.item.v1",
                          "data": {
                            "id": "b"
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of("seq", 0, "payload", Map.of("id", "a")),
                        Map.of("seq", 1, "payload", Map.of("id", "b"))
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenForeachWithExportAs_thenAccumulatesWorkflowContextAcrossConsumedEvents(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "sumAmounts": {
                    "listen": {
                      "to": {
                        "all": [
                          {
                            "with": {
                              "type": "com.example.tx.v1"
                            }
                          },
                          {
                            "with": {
                              "type": "com.example.tx.v1"
                            }
                          }
                        ]
                      }
                    },
                    "foreach": {
                      "export": {
                        "as": "${ $context + { total: (($context.total // 0) + .amount) } }"
                      }
                    }
                  }
                },
                {
                  "readContext": {
                    "set": "${ $context.total }"
                  }
                }
              ]
            }
            """
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emit1": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/tx",
                          "type": "com.example.tx.v1",
                          "data": {
                            "amount": 15
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emit2": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/tx",
                          "type": "com.example.tx.v1",
                          "data": {
                            "amount": 25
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .extracting(Execution::output)
            .isEqualTo(40);
    }

    @Test
    void givenForeachWithOutputAs_thenTransformsEachItemInListenOutputArray(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "collectIds": {
                    "listen": {
                      "to": {
                        "all": [
                          {
                            "with": {
                              "type": "com.example.msg.v1"
                            }
                          },
                          {
                            "with": {
                              "type": "com.example.msg.v1"
                            }
                          }
                        ]
                      }
                    },
                    "foreach": {
                      "output": {
                        "as": {
                          "id": "${ .id }",
                          "upper": "${ .text | ascii_upcase }"
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emit1": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/chat",
                          "type": "com.example.msg.v1",
                          "data": {
                            "id": "1",
                            "text": "hello"
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emit2": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/chat",
                          "type": "com.example.msg.v1",
                          "data": {
                            "id": "2",
                            "text": "world"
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of("id", "1", "upper", "HELLO"),
                        Map.of("id", "2", "upper", "WORLD")
                    ),
                    List.of()
                )
            );
    }

    @Test
    void givenListenerStartedBeforeEmitter_thenReceivesEmittedEventData(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitOrder": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.created.v1"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "publishOrder": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.created.v1",
                          "data": {
                            "orderId": "ord-1",
                            "amount": 99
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(List.of(Map.of("orderId", "ord-1", "amount", 99)), List.of()));
    }

    @Test
    void givenListenReadEnvelope_thenReturnsCloudEventEnvelope(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEnvelope": {
                    "listen": {
                      "read": "envelope",
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.invoice.issued.v1"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "publishInvoice": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "inv-event-1",
                          "source": "https://billing.example.com",
                          "type": "com.example.invoice.issued.v1",
                          "time": "2020-01-01T00:00:00Z",
                          "subject": "inv-99",
                          "datacontenttype": "application/json",
                          "data": {
                            "invoiceId": "inv-99",
                            "total": 250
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(
                        Map.of(
                            "specversion",
                            "1.0",
                            "id",
                            "inv-event-1",
                            "source",
                            "https://billing.example.com",
                            "type",
                            "com.example.invoice.issued.v1",
                            "time",
                            "2020-01-01T00:00:00Z",
                            "subject",
                            "inv-99",
                            "datacontenttype",
                            "application/json",
                            "data",
                            Map.of("invoiceId", "inv-99", "total", 250)
                        )
                    ),
                    List.of()
                )
            );
    }

    @ParameterizedTest
    @ValueSource(strings = { "data", "raw" })
    void givenListenReadNonEnvelope_thenReturnsCloudEventData(String read, Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitEnvelope": {
                    "listen": {
                      "read": "%s",
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.invoice.issued.v1"
                          }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """.formatted(read)
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "publishInvoice": {
                    "emit": {
                      "event": {
                        "with": {
                          "id": "inv-event-1",
                          "source": "https://billing.example.com",
                          "type": "com.example.invoice.issued.v1",
                          "time": "2020-01-01T00:00:00Z",
                          "subject": "inv-99",
                          "datacontenttype": "application/json",
                          "data": {
                            "invoiceId": "inv-99",
                            "total": 250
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(List.of(Map.of("invoiceId", "inv-99", "total", 250)), List.of())
            );
    }

    @Test
    void givenListenToAll_thenAwaitsEveryEventBeforeCompleting(Workflows workflows)
        throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitCheckoutCompletion": {
                    "listen": {
                      "to": {
                        "all": [
                          {
                            "with": {
                              "type": "com.example.payment.authorized.v1"
                            }
                          },
                          {
                            "with": {
                              "type": "com.example.inventory.reserved.v1"
                            }
                          }
                        ]
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitAuth": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/payments",
                          "type": "com.example.payment.authorized.v1",
                          "data": {
                            "step": "payment"
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitInventory": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/inventory",
                          "type": "com.example.inventory.reserved.v1",
                          "data": {
                            "step": "inventory"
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(
                    List.of(Map.of("step", "payment"), Map.of("step", "inventory")),
                    List.of()
                )
            );
    }

    @Test
    void givenListenToAnyWithUntil_thenStopsOnUntilEventAndExcludesUntilEventFromOutput(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "collectUntilDone": {
                    "listen": {
                      "to": {
                        "any": [
                          {
                            "with": {
                              "type": "com.example.batch.item.v1"
                            }
                          }
                        ],
                        "until": {
                          "one": {
                            "with": {
                              "type": "com.example.batch.completed.v1"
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitFirstItem": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/batch",
                          "type": "com.example.batch.item.v1",
                          "data": {
                            "item": "one"
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitSecondItem": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/batch",
                          "type": "com.example.batch.item.v1",
                          "data": {
                            "item": "two"
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitCompleted": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/batch",
                          "type": "com.example.batch.completed.v1",
                          "data": {
                            "done": true
                          }
                        }
                      }
                    }
                  }
                },
                {
                  "emitAfterCompleted": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/batch",
                          "type": "com.example.batch.item.v1",
                          "data": {
                            "item": "three"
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
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(
                new Execution(List.of(Map.of("item", "one"), Map.of("item", "two")), List.of())
            );
    }

    @Test
    void givenNonExpressionExtensionProperty_whenEventValueIsBooleanOrFilterIsBoolean_thenAppliesExpectedMatchingRule(
        Workflows workflows
    ) throws IOException {
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "listener",
                "version": "1.0.0"
              },
              "do": [
                {
                  "awaitFlaggedEvent": {
                    "listen": {
                      "to": {
                        "one": {
                          "with": {
                            "type": "com.example.order.flagged.v1",
                            "audited": true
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
        workflows.addDefinition(
            """
            {
              "document": {
                "dsl": "1.1.0",
                "namespace": "namespace",
                "name": "emitter",
                "version": "1.0.0"
              },
              "do": [
                {
                  "emitFalseAudited": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.flagged.v1",
                          "audited": false,
                          "data": { "stage": "false-audited" }
                        }
                      }
                    }
                  }
                },
                {
                  "emitTrueAudited": {
                    "emit": {
                      "event": {
                        "with": {
                          "source": "/orders",
                          "type": "com.example.order.flagged.v1",
                          "audited": true,
                          "data": { "stage": "audited-ok" }
                        }
                      }
                    }
                  }
                }
              ]
            }
            """
        );
        var listener = workflows.execution("namespace", "listener", Semver.create(1, 0, 0));
        var emitter = workflows.execution("namespace", "emitter", Semver.create(1, 0, 0));
        assertThat(emitter)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(Map.of(), List.of()));
        assertThat(listener)
            .succeedsWithin(Duration.ofSeconds(3))
            .isEqualTo(new Execution(List.of(Map.of("stage", "audited-ok")), List.of()));
    }
}
