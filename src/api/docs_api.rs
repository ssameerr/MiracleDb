use crate::api::auto::schema::TableSchema;
use crate::docs::{
    generate_data_dictionary, generate_erd_mermaid, infer_foreign_keys, ApiInfo, BodyDoc,
    DataDictionaryColumn, DataDictionaryTable, DocGenerator, EndpointDoc, ParameterDoc,
    ParameterLocation, PropertyDoc, ResponseDoc, SchemaDoc,
};
use axum::{
    response::{Html, IntoResponse},
    Extension, Json,
};
use serde_json::Value;
use std::sync::Arc;

fn json_body(schema: SchemaDoc, example: Option<Value>) -> BodyDoc {
    BodyDoc {
        content_type: "application/json".to_string(),
        schema,
        example,
    }
}

fn prop(
    name: &str,
    property_type: &str,
    description: &str,
    nullable: bool,
    example: Option<Value>,
) -> PropertyDoc {
    PropertyDoc {
        name: name.to_string(),
        property_type: property_type.to_string(),
        description: description.to_string(),
        nullable,
        example,
    }
}

fn path_param(name: &str, param_type: &str, description: &str) -> ParameterDoc {
    ParameterDoc {
        name: name.to_string(),
        location: ParameterLocation::Path,
        description: description.to_string(),
        required: true,
        param_type: param_type.to_string(),
        default: None,
        example: None,
    }
}

fn query_param(
    name: &str,
    param_type: &str,
    description: &str,
    required: bool,
    default: Option<&str>,
) -> ParameterDoc {
    ParameterDoc {
        name: name.to_string(),
        location: ParameterLocation::Query,
        description: description.to_string(),
        required,
        param_type: param_type.to_string(),
        default: default.map(str::to_string),
        example: None,
    }
}

fn map_column_openapi_type(data_type: &str) -> &'static str {
    let lower = data_type.to_ascii_lowercase();
    if lower.starts_with("int")
        || lower.starts_with("uint")
        || matches!(lower.as_str(), "integer" | "bigint" | "smallint")
    {
        "integer"
    } else if lower.starts_with("float")
        || lower.starts_with("decimal")
        || matches!(lower.as_str(), "numeric" | "double" | "real")
    {
        "number"
    } else if lower.starts_with("bool") {
        "boolean"
    } else if lower.starts_with("list")
        || lower.starts_with("fixedsizelist")
        || lower == "array"
    {
        "array"
    } else if matches!(lower.as_str(), "json" | "jsonb" | "struct") {
        "object"
    } else {
        "string"
    }
}

fn table_row_schema_doc(table_schema: &TableSchema) -> SchemaDoc {
    let properties = table_schema
        .columns
        .iter()
        .map(|col| {
            prop(
                &col.name,
                map_column_openapi_type(&col.data_type),
                &format!("Column: {}", col.name),
                col.nullable,
                None,
            )
        })
        .collect();
    let required = table_schema
        .columns
        .iter()
        .filter(|col| !col.nullable)
        .map(|col| col.name.clone())
        .collect();
    SchemaDoc {
        schema_type: "object".to_string(),
        properties,
        required,
    }
}

fn add_system_endpoints(gen: &mut DocGenerator) {
    gen.add_endpoint(EndpointDoc {
        path: "/health".to_string(),
        method: "GET".to_string(),
        summary: "Health Check".to_string(),
        description: "Returns 200 OK if the server is running and accessible.".to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Server is healthy".to_string(),
            body: None,
        }],
        tags: vec!["System".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/metrics".to_string(),
        method: "GET".to_string(),
        summary: "Prometheus Metrics".to_string(),
        description: "Exposes system metrics for Prometheus scraping.".to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Prometheus metrics exposition text".to_string(),
            body: None,
        }],
        tags: vec!["System".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/docs/openapi.json".to_string(),
        method: "GET".to_string(),
        summary: "OpenAPI Specification".to_string(),
        description: "Returns the live OpenAPI 3.0 specification including introspected Auto-API table schemas.".to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "OpenAPI 3.0 JSON document".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("openapi", "string", "OpenAPI version", false, Some(serde_json::json!("3.0.0"))),
                        prop("info", "object", "API metadata", false, None),
                        prop("paths", "object", "Registered API paths", false, None),
                        prop("components", "object", "Reusable schemas and security schemes", false, None),
                    ],
                    required: vec!["openapi".to_string(), "info".to_string(), "paths".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["System".to_string()],
        deprecated: false,
    });
}

fn add_query_and_signal_endpoints(gen: &mut DocGenerator) {
    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/sql".to_string(),
        method: "POST".to_string(),
        summary: "Execute SQL".to_string(),
        description: "Execute a SQL query against the MiracleEngine.".to_string(),
        parameters: vec![],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![prop(
                    "query",
                    "string",
                    "SQL query string",
                    false,
                    Some(serde_json::json!("SELECT * FROM users")),
                )],
                required: vec!["query".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Query executed successfully".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("status", "string", "success or error", false, None),
                        prop("data", "array", "Result rows", true, None),
                        prop("error", "string", "Error message", true, None),
                    ],
                    required: vec!["status".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Query".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/metadata".to_string(),
        method: "GET".to_string(),
        summary: "Database Metadata".to_string(),
        description: "Returns registered table names and column names for CLI/IDE discovery.".to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Database metadata".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("tables", "array", "Registered table names", false, None),
                        prop("columns", "array", "Discovered column names", false, None),
                    ],
                    required: vec!["tables".to_string(), "columns".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Query".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/logs/ingest".to_string(),
        method: "POST".to_string(),
        summary: "Ingest Log Causal Signal".to_string(),
        description: "Ingests a structured log entry and optionally runs anomaly detection that signals Nucleus attention.".to_string(),
        parameters: vec![],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![
                    prop("entry", "object", "Structured log entry payload", false, None),
                    prop(
                        "detect_anomalies",
                        "boolean",
                        "Whether to run anomaly detection and signal Nucleus",
                        false,
                        Some(serde_json::json!(true)),
                    ),
                    prop(
                        "window_size",
                        "integer",
                        "Rolling window size for anomaly detection",
                        false,
                        Some(serde_json::json!(50)),
                    ),
                ],
                required: vec!["entry".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Log entry ingested".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("status", "string", "Ingestion status", false, Some(serde_json::json!("ingested"))),
                        prop("anomalies_detected", "integer", "Number of anomalies signaled", false, Some(serde_json::json!(0))),
                    ],
                    required: vec!["status".to_string(), "anomalies_detected".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Causal Signals".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/quality/check".to_string(),
        method: "POST".to_string(),
        summary: "Run Data Quality Check".to_string(),
        description: "Evaluates column completeness and outliers and signals Nucleus attention when thresholds are breached.".to_string(),
        parameters: vec![],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![
                    prop("table", "string", "Target table name", false, Some(serde_json::json!("orders"))),
                    prop("column", "string", "Target column name", false, Some(serde_json::json!("amount"))),
                    prop("values", "array", "Stringified column values to evaluate", false, None),
                    prop("numeric_values", "array", "Optional numeric values for outlier analysis", true, None),
                    prop(
                        "min_completeness",
                        "number",
                        "Minimum completeness ratio threshold (0.0 - 1.0)",
                        false,
                        Some(serde_json::json!(0.95)),
                    ),
                ],
                required: vec!["table".to_string(), "column".to_string(), "values".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Quality report returned".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("table", "string", "Evaluated table name", false, None),
                        prop("column", "string", "Evaluated column name", false, None),
                        prop("passed", "boolean", "Whether all quality checks passed", false, None),
                    ],
                    required: vec![],
                },
                None,
            )),
        }],
        tags: vec!["Causal Signals".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/agent/run".to_string(),
        method: "POST".to_string(),
        summary: "Run RLM Agent".to_string(),
        description: "Submit a goal to the Recursive Language Model agent.".to_string(),
        parameters: vec![],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![prop(
                    "goal",
                    "string",
                    "Natural language goal description",
                    false,
                    Some(serde_json::json!("Analyze active users in the last 24h")),
                )],
                required: vec!["goal".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Agent finished execution".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("status", "string", "Execution status", false, Some(serde_json::json!("success"))),
                        prop("result", "string", "Agent output", false, None),
                    ],
                    required: vec!["status".to_string(), "result".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["AI Agent".to_string()],
        deprecated: false,
    });
}

fn add_why_endpoints(gen: &mut DocGenerator) {
    gen.add_endpoint(EndpointDoc {
        path: "/api/why/attention".to_string(),
        method: "GET".to_string(),
        summary: "List Attention Cards (Why First)".to_string(),
        description: "Returns high-urgency entities ordered by spin descending following Why -> Which -> What -> When -> Where.".to_string(),
        parameters: vec![query_param(
            "min_spin",
            "number",
            "Minimum absolute spin threshold to include",
            false,
            Some("0.0"),
        )],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Ordered list of attention cards".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("min_spin", "number", "Applied minimum spin threshold", false, Some(serde_json::json!(0.5))),
                        prop("items", "array", "Attention cards ordered by |spin| descending", false, None),
                    ],
                    required: vec!["min_spin".to_string(), "items".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Why".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/why/entity/{id}".to_string(),
        method: "GET".to_string(),
        summary: "Walk Single Entity (Why -> How)".to_string(),
        description: "Returns the full Why -> Which -> What -> When -> Where -> How walk card for an entity id (Nucleus atoms use nucleus:{atom_id}).".to_string(),
        parameters: vec![path_param(
            "id",
            "string",
            "Store-qualified entity identifier (e.g. nucleus:alert-1)",
        )],
        request_body: None,
        responses: vec![
            ResponseDoc {
                status_code: 200,
                description: "Entity walk card".to_string(),
                body: Some(json_body(
                    SchemaDoc {
                        schema_type: "object".to_string(),
                        properties: vec![
                            prop("why", "object", "Cause and spin urgency", false, None),
                            prop("which", "object", "Stable entity identifier", false, None),
                            prop("what", "object", "Ontology type, label, and payload", false, None),
                            prop("when", "object", "Last change timestamp (unix seconds)", false, None),
                            prop("where", "object", "Source-of-truth store provenance", false, None),
                            prop("how", "array", "Outgoing edges and follow-up links", false, None),
                        ],
                        required: vec![
                            "why".to_string(),
                            "which".to_string(),
                            "what".to_string(),
                            "when".to_string(),
                            "where".to_string(),
                            "how".to_string(),
                        ],
                    },
                    None,
                )),
            },
            ResponseDoc {
                status_code: 404,
                description: "Entity not found".to_string(),
                body: None,
            },
        ],
        tags: vec!["Why".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/why/which".to_string(),
        method: "POST".to_string(),
        summary: "Similarity Which Picker (hash-384)".to_string(),
        description: "Finds the top-k matching knowledge graph entities for a natural language query using hash-384 embeddings.".to_string(),
        parameters: vec![],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![
                    prop(
                        "text",
                        "string",
                        "Query text to embed and match",
                        false,
                        Some(serde_json::json!("payment fraud spike")),
                    ),
                    prop(
                        "k",
                        "integer",
                        "Maximum number of similarity hits to return",
                        false,
                        Some(serde_json::json!(5)),
                    ),
                ],
                required: vec!["text".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Similarity hits".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("query", "string", "Original query text", false, None),
                        prop("k", "integer", "Requested hit limit", false, None),
                        prop("hits", "array", "Ranked entity similarity hits", false, None),
                    ],
                    required: vec!["query".to_string(), "k".to_string(), "hits".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Why".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/why/ontology".to_string(),
        method: "GET".to_string(),
        summary: "Inspect Automatic Ontology".to_string(),
        description: "Returns the automatically inferred entity types, relation types, and live knowledge graph stats.".to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Inferred ontology and graph statistics".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("ontology", "object", "Inferred entity types and relations", false, None),
                        prop("stats", "object", "Knowledge graph counts and source breakdown", true, None),
                    ],
                    required: vec!["ontology".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Why".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/why/rebuild".to_string(),
        method: "POST".to_string(),
        summary: "Rebuild Knowledge Graph".to_string(),
        description: "Triggers a live projection rebuild of the derived knowledge graph from SQL, Tantivy, Nucleus, and petgraph sources.".to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Rebuild completed with statistics".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("status", "string", "Rebuild status", false, Some(serde_json::json!("rebuilt"))),
                        prop("stats", "object", "Entity and edge rebuild statistics", false, None),
                    ],
                    required: vec!["status".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Why".to_string()],
        deprecated: false,
    });
}

fn add_nucleus_endpoints(gen: &mut DocGenerator) {
    gen.add_endpoint(EndpointDoc {
        path: "/nucleus/atoms".to_string(),
        method: "GET".to_string(),
        summary: "List Nucleus Atoms".to_string(),
        description: "Lists reactive in-memory atoms in the Nucleus working set.".to_string(),
        parameters: vec![
            query_param("limit", "integer", "Maximum number of atoms to return", false, None),
            query_param("offset", "integer", "Pagination offset", false, None),
        ],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "List of atoms".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "array".to_string(),
                    properties: vec![],
                    required: vec![],
                },
                None,
            )),
        }],
        tags: vec!["Nucleus".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/nucleus/atoms".to_string(),
        method: "POST".to_string(),
        summary: "Create Nucleus Atom".to_string(),
        description: "Creates a new reactive atom with optional spin, electron links, and causal provenance.".to_string(),
        parameters: vec![],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![
                    prop("id", "string", "Raw atom identifier", false, Some(serde_json::json!("alert-1"))),
                    prop("nucleus", "object", "JSON payload stored in the atom", false, None),
                    prop("spin", "number", "Initial urgency spin (-1.0 to 1.0)", true, Some(serde_json::json!(0.85))),
                    prop("electrons", "array", "Linked atom ids", true, None),
                    prop("cause", "object", "Optional Cause provenance ({source, source_id, reason, at})", true, None),
                ],
                required: vec!["id".to_string(), "nucleus".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 201,
            description: "Atom created".to_string(),
            body: None,
        }],
        tags: vec!["Nucleus".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/nucleus/atoms/{id}".to_string(),
        method: "GET".to_string(),
        summary: "Get Nucleus Atom".to_string(),
        description: "Retrieves a single atom by its raw Nucleus id.".to_string(),
        parameters: vec![path_param("id", "string", "Raw atom identifier")],
        request_body: None,
        responses: vec![
            ResponseDoc {
                status_code: 200,
                description: "Atom details".to_string(),
                body: None,
            },
            ResponseDoc {
                status_code: 404,
                description: "Atom not found".to_string(),
                body: None,
            },
        ],
        tags: vec!["Nucleus".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/nucleus/atoms/{id}".to_string(),
        method: "PUT".to_string(),
        summary: "Update Nucleus Atom".to_string(),
        description: "Updates an atom's nucleus payload and optionally replaces its causal provenance.".to_string(),
        parameters: vec![path_param("id", "string", "Raw atom identifier")],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![
                    prop("nucleus", "object", "Updated JSON payload", false, None),
                    prop("cause", "object", "Optional Cause provenance; omitted preserves last_cause", true, None),
                ],
                required: vec!["nucleus".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Atom updated".to_string(),
            body: None,
        }],
        tags: vec!["Nucleus".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/nucleus/atoms/{id}".to_string(),
        method: "DELETE".to_string(),
        summary: "Delete Nucleus Atom".to_string(),
        description: "Removes an atom from the Nucleus working set.".to_string(),
        parameters: vec![path_param("id", "string", "Raw atom identifier")],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 204,
            description: "Atom deleted".to_string(),
            body: None,
        }],
        tags: vec!["Nucleus".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/nucleus/atoms/{id}/spin".to_string(),
        method: "PUT".to_string(),
        summary: "Update Atom Spin".to_string(),
        description: "Updates an atom's urgency spin and optional Cause provenance.".to_string(),
        parameters: vec![path_param("id", "string", "Raw atom identifier")],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![
                    prop("spin", "number", "New urgency spin value", false, Some(serde_json::json!(0.95))),
                    prop("cause", "object", "Optional Cause provenance; omitted preserves last_cause", true, None),
                ],
                required: vec!["spin".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Spin updated".to_string(),
            body: None,
        }],
        tags: vec!["Nucleus".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/nucleus/stream".to_string(),
        method: "GET".to_string(),
        summary: "Stream Nucleus Changes (SSE)".to_string(),
        description: "Streams real-time AtomChange events over Server-Sent Events (text/event-stream).".to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "SSE event stream of Nucleus changes".to_string(),
            body: Some(BodyDoc {
                content_type: "text/event-stream".to_string(),
                schema: SchemaDoc {
                    schema_type: "string".to_string(),
                    properties: vec![],
                    required: vec![],
                },
                example: None,
            }),
        }],
        tags: vec!["Nucleus".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/nucleus/topology".to_string(),
        method: "GET".to_string(),
        summary: "Nucleus Topology".to_string(),
        description: "Returns the current atom-and-electron topology graph snapshot.".to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Nucleus topology graph".to_string(),
            body: None,
        }],
        tags: vec!["Nucleus".to_string()],
        deprecated: false,
    });
}

fn add_mcp_endpoints(gen: &mut DocGenerator) {
    gen.add_endpoint(EndpointDoc {
        path: "/mcp/tools".to_string(),
        method: "GET".to_string(),
        summary: "List MCP Tools".to_string(),
        description: "Lists Model Context Protocol tools exposed for LLM agents (SQL, schema, and Why walk tools).".to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Array of MCP tool descriptors".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "array".to_string(),
                    properties: vec![],
                    required: vec![],
                },
                None,
            )),
        }],
        tags: vec!["MCP".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/mcp/execute".to_string(),
        method: "POST".to_string(),
        summary: "Execute MCP Tool".to_string(),
        description: "Executes a registered Model Context Protocol tool against the live MiracleEngine and Why knowledge graph.".to_string(),
        parameters: vec![],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![
                    prop("tool", "string", "Name of the MCP tool to invoke", false, Some(serde_json::json!("why_attention"))),
                    prop("parameters", "object", "Tool-specific JSON arguments", false, Some(serde_json::json!({"min_spin": 0.5}))),
                    prop("request_id", "string", "Optional caller correlation id", true, None),
                ],
                required: vec!["tool".to_string(), "parameters".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Tool execution result".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("request_id", "string", "Echoed caller request id", true, None),
                        prop("result", "object", "Tool output payload", true, None),
                        prop("error", "string", "Error description when execution fails", true, None),
                    ],
                    required: vec![],
                },
                None,
            )),
        }],
        tags: vec!["MCP".to_string()],
        deprecated: false,
    });
}

fn add_lineage_export_and_realtime_endpoints(gen: &mut DocGenerator) {
    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/lineage".to_string(),
        method: "GET".to_string(),
        summary: "Get Data Lineage Graph".to_string(),
        description: "Returns the full data lineage graph tracked by the attached LineageManager."
            .to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![
            ResponseDoc {
                status_code: 200,
                description: "Lineage graph".to_string(),
                body: Some(json_body(
                    SchemaDoc {
                        schema_type: "object".to_string(),
                        properties: vec![],
                        required: vec![],
                    },
                    None,
                )),
            },
            ResponseDoc {
                status_code: 503,
                description: "Lineage manager not attached".to_string(),
                body: None,
            },
        ],
        tags: vec!["Lineage".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/lineage/{node_id}".to_string(),
        method: "GET".to_string(),
        summary: "Get Node Lineage & Impact".to_string(),
        description:
            "Returns upstream dependencies, downstream dependents, and impact analysis for a lineage node."
                .to_string(),
        parameters: vec![path_param("node_id", "string", "Lineage node identifier")],
        request_body: None,
        responses: vec![
            ResponseDoc {
                status_code: 200,
                description: "Node lineage and impact analysis".to_string(),
                body: Some(json_body(
                    SchemaDoc {
                        schema_type: "object".to_string(),
                        properties: vec![
                            prop("node_id", "string", "Requested lineage node identifier", false, None),
                            prop("upstream", "array", "Upstream lineage nodes", false, None),
                            prop("downstream", "array", "Downstream lineage nodes", false, None),
                            prop("impact", "object", "Impact analysis summary", false, None),
                        ],
                        required: vec![
                            "node_id".to_string(),
                            "upstream".to_string(),
                            "downstream".to_string(),
                            "impact".to_string(),
                        ],
                    },
                    None,
                )),
            },
            ResponseDoc {
                status_code: 503,
                description: "Lineage manager not attached".to_string(),
                body: None,
            },
        ],
        tags: vec!["Lineage".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/export/{table}".to_string(),
        method: "GET".to_string(),
        summary: "Export Table Data".to_string(),
        description: "Exports all rows from a table in csv, json, or jsonl format.".to_string(),
        parameters: vec![
            path_param("table", "string", "Target table name"),
            query_param(
                "format",
                "string",
                "Export format: csv, json, or jsonl",
                false,
                Some("json"),
            ),
        ],
        request_body: None,
        responses: vec![
            ResponseDoc {
                status_code: 200,
                description: "Exported table payload (application/json, text/csv, or application/x-ndjson)".to_string(),
                body: None,
            },
            ResponseDoc {
                status_code: 400,
                description: "Unsupported export format".to_string(),
                body: None,
            },
            ResponseDoc {
                status_code: 404,
                description: "Table not found".to_string(),
                body: None,
            },
        ],
        tags: vec!["Export".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/presence".to_string(),
        method: "GET".to_string(),
        summary: "List Online Users".to_string(),
        description: "Evicts expired entries and returns currently online users.".to_string(),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Online users list".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("online_users", "array", "Active user ids", false, None),
                        prop("count", "integer", "Number of active users", false, Some(serde_json::json!(0))),
                    ],
                    required: vec!["online_users".to_string(), "count".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Realtime".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/presence".to_string(),
        method: "POST".to_string(),
        summary: "Update Presence Heartbeat".to_string(),
        description: "Records a presence heartbeat for a user with optional metadata and TTL.".to_string(),
        parameters: vec![],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![
                    prop("user_id", "string", "User identifier", false, Some(serde_json::json!("alice"))),
                    prop("metadata", "object", "Optional user metadata", true, None),
                    prop("ttl_secs", "integer", "Presence TTL in seconds", true, Some(serde_json::json!(60))),
                ],
                required: vec!["user_id".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Presence updated".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("user_id", "string", "User identifier", false, None),
                        prop("online", "boolean", "Whether user is marked online", false, Some(serde_json::json!(true))),
                        prop("ttl_secs", "integer", "Applied TTL in seconds", false, Some(serde_json::json!(60))),
                    ],
                    required: vec!["user_id".to_string(), "online".to_string(), "ttl_secs".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Realtime".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/api/v1/pubsub/{channel}".to_string(),
        method: "POST".to_string(),
        summary: "Publish Pub/Sub Message".to_string(),
        description: "Publishes a JSON message to a named Pub/Sub broadcast channel.".to_string(),
        parameters: vec![path_param("channel", "string", "Pub/Sub channel name")],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![
                    prop("payload", "object", "Message payload JSON", false, None),
                    prop("sender", "string", "Optional sender identifier", true, None),
                ],
                required: vec!["payload".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "Message published".to_string(),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![
                        prop("channel", "string", "Target channel name", false, None),
                        prop("delivered", "integer", "Subscriber count notified", false, Some(serde_json::json!(0))),
                    ],
                    required: vec!["channel".to_string(), "delivered".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Realtime".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: "/events/table/{name}".to_string(),
        method: "GET".to_string(),
        summary: "Stream Table Mutations (SSE)".to_string(),
        description: "Streams live table mutation events over Server-Sent Events (text/event-stream).".to_string(),
        parameters: vec![path_param("name", "string", "Table name to subscribe to")],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: "SSE stream of table mutations".to_string(),
            body: Some(BodyDoc {
                content_type: "text/event-stream".to_string(),
                schema: SchemaDoc {
                    schema_type: "string".to_string(),
                    properties: vec![],
                    required: vec![],
                },
                example: None,
            }),
        }],
        tags: vec!["Realtime".to_string()],
        deprecated: false,
    });
}

fn add_auto_table_endpoints(gen: &mut DocGenerator, table_name: &str, table_schema: &TableSchema) {
    let base_path = format!("/api/v1/auto/tables/{}", table_name);
    let row_schema = table_row_schema_doc(table_schema);

    gen.add_endpoint(EndpointDoc {
        path: base_path.clone(),
        method: "GET".to_string(),
        summary: format!("List '{}' Rows", table_name),
        description: format!(
            "Auto-generated endpoint returning rows from table '{}'.",
            table_name
        ),
        parameters: vec![
            query_param("limit", "integer", "Maximum rows to return", false, None),
            query_param("offset", "integer", "Row offset for pagination", false, None),
        ],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: format!("Rows from '{}'", table_name),
            body: Some(json_body(
                SchemaDoc {
                    schema_type: "object".to_string(),
                    properties: vec![prop("data", "array", "Table rows", false, None)],
                    required: vec!["data".to_string()],
                },
                None,
            )),
        }],
        tags: vec!["Auto API".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: base_path.clone(),
        method: "POST".to_string(),
        summary: format!("Insert '{}' Row", table_name),
        description: format!(
            "Auto-generated endpoint to insert a row into table '{}'.",
            table_name
        ),
        parameters: vec![],
        request_body: Some(json_body(row_schema, None)),
        responses: vec![ResponseDoc {
            status_code: 201,
            description: format!("Row inserted into '{}'", table_name),
            body: None,
        }],
        tags: vec!["Auto API".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: format!("{}/schema", base_path),
        method: "GET".to_string(),
        summary: format!("Get '{}' Schema", table_name),
        description: format!(
            "Returns the discovered schema metadata for table '{}'.",
            table_name
        ),
        parameters: vec![],
        request_body: None,
        responses: vec![ResponseDoc {
            status_code: 200,
            description: format!("Discovered schema for '{}'", table_name),
            body: None,
        }],
        tags: vec!["Auto API".to_string()],
        deprecated: false,
    });

    gen.add_endpoint(EndpointDoc {
        path: format!("{}/search", base_path),
        method: "POST".to_string(),
        summary: format!("Search '{}'", table_name),
        description: format!(
            "Auto-generated multi-modal search endpoint for table '{}'.",
            table_name
        ),
        parameters: vec![],
        request_body: Some(json_body(
            SchemaDoc {
                schema_type: "object".to_string(),
                properties: vec![
                    prop("query", "string", "Search query text or expression", false, None),
                    prop("search_type", "string", "Search mode (text, vector, semantic, sql)", true, None),
                    prop("limit", "integer", "Maximum number of hits to return", true, Some(serde_json::json!(20))),
                ],
                required: vec!["query".to_string()],
            },
            None,
        )),
        responses: vec![ResponseDoc {
            status_code: 200,
            description: format!("Search results for '{}'", table_name),
            body: None,
        }],
        tags: vec!["Auto API".to_string()],
        deprecated: false,
    });
}

/// Build the live OpenAPI 3.0 specification for MiracleDb, including dynamic Auto-API table schemas.
pub async fn build_openapi_spec(engine: &crate::engine::MiracleEngine) -> Value {
    let mut gen = DocGenerator::new(ApiInfo {
        title: "MiracleDb API".to_string(),
        version: "0.1.0".to_string(),
        description: "The Ultimate Database API - SQL, Vector, Graph, Streams, Nucleus, Why Knowledge Layer, and MCP. Use 'Authorize' button to add Bearer token.".to_string(),
        contact: Some("support@miracledb.com".to_string()),
        license: Some("Commercial".to_string()),
    });

    add_system_endpoints(&mut gen);
    add_query_and_signal_endpoints(&mut gen);
    add_why_endpoints(&mut gen);
    add_nucleus_endpoints(&mut gen);
    add_mcp_endpoints(&mut gen);
    add_lineage_export_and_realtime_endpoints(&mut gen);

    let tables = engine.list_tables().await;
    for table_name in tables {
        let discovered =
            crate::api::auto::schema::discover_table_schema(&table_name, engine)
                .await
                .ok();
        if let Some(table_schema) = discovered {
            gen.add_schema(&table_name, table_schema.to_openapi_schema());
            add_auto_table_endpoints(&mut gen, &table_name, &table_schema);
        }
    }

    gen.to_openapi()
}

/// Serves the OpenAPI 3.0 JSON spec
pub async fn openapi_json(
    Extension(engine): Extension<Arc<crate::engine::MiracleEngine>>,
) -> Json<Value> {
    Json(build_openapi_spec(engine.as_ref()).await)
}

async fn collect_data_dictionary_tables(
    engine: &crate::engine::MiracleEngine,
) -> Vec<DataDictionaryTable> {
    let mut table_names = engine.list_tables().await;
    table_names.sort();

    let mut tables = Vec::with_capacity(table_names.len());
    for table_name in table_names {
        let Ok(table_schema) =
            crate::api::auto::schema::discover_table_schema(&table_name, engine).await
        else {
            continue;
        };

        let columns = table_schema
            .columns
            .iter()
            .map(|col| {
                let foreign_key = table_schema
                    .foreign_keys
                    .iter()
                    .find(|fk| fk.column == col.name)
                    .map(|fk| format!("{}.{}", fk.referenced_table, fk.referenced_column));
                let description = col
                    .special_type
                    .as_ref()
                    .map(|special| format!("{:?}", special));
                DataDictionaryColumn {
                    name: col.name.clone(),
                    data_type: col.data_type.clone(),
                    nullable: col.nullable,
                    primary_key: col.is_primary_key || table_schema.primary_key.contains(&col.name),
                    foreign_key,
                    description,
                }
            })
            .collect();

        tables.push(DataDictionaryTable {
            name: table_name,
            description: None,
            columns,
        });
    }

    tables
}

/// Serves the live Data Dictionary JSON for all registered tables.
pub async fn data_dictionary(
    Extension(engine): Extension<Arc<crate::engine::MiracleEngine>>,
) -> impl IntoResponse {
    let tables = collect_data_dictionary_tables(engine.as_ref()).await;
    Json(generate_data_dictionary(&tables))
}

/// Serves a live Mermaid `erDiagram` (`text/plain`) with inferred FK links.
pub async fn erd_diagram(
    Extension(engine): Extension<Arc<crate::engine::MiracleEngine>>,
) -> impl IntoResponse {
    let tables = collect_data_dictionary_tables(engine.as_ref()).await;
    let links = infer_foreign_keys(&tables);
    let mermaid = generate_erd_mermaid(&tables, &links);
    (
        [(axum::http::header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        mermaid,
    )
}

/// Query parameters for catalog search.
#[derive(Debug, serde::Deserialize)]
pub struct CatalogSearchParams {
    pub q: Option<String>,
}

/// Searches table names, column names, and column data types across registered tables.
pub async fn search_catalog(
    Extension(engine): Extension<Arc<crate::engine::MiracleEngine>>,
    axum::extract::Query(params): axum::extract::Query<CatalogSearchParams>,
) -> impl IntoResponse {
    let query = params.q.unwrap_or_default();
    let needle = query.trim().to_ascii_lowercase();

    let mut table_names = engine.list_tables().await;
    table_names.sort();

    let mut matches = Vec::new();
    for table_name in table_names {
        if needle.is_empty() || table_name.to_ascii_lowercase().contains(&needle) {
            matches.push(serde_json::json!({
                "kind": "table",
                "table": table_name,
                "column": Value::Null,
                "data_type": Value::Null,
                "nullable": Value::Null,
            }));
        }

        if let Ok(table_schema) =
            crate::api::auto::schema::discover_table_schema(&table_name, engine.as_ref()).await
        {
            for col in table_schema.columns {
                if needle.is_empty()
                    || col.name.to_ascii_lowercase().contains(&needle)
                    || col.data_type.to_ascii_lowercase().contains(&needle)
                {
                    matches.push(serde_json::json!({
                        "kind": "column",
                        "table": table_name,
                        "column": col.name,
                        "data_type": col.data_type,
                        "nullable": col.nullable,
                    }));
                }
            }
        }
    }

    let total = matches.len();
    Json(serde_json::json!({
        "query": query,
        "matches": matches,
        "total": total,
    }))
}

/// Serves the self-contained visual SQL query builder UI.
pub async fn visual_query_builder() -> impl IntoResponse {
    (
        [(axum::http::header::CONTENT_TYPE, "text/html; charset=utf-8")],
        include_str!("query_builder.html"),
    )
}

/// Serves the Swagger UI HTML
pub async fn swagger_ui() -> impl IntoResponse {
    Html(
        r#"
<!DOCTYPE html>
<html lang="en">
  <head>
    <meta charset="UTF-8">
    <title>MiracleDb Swagger UI</title>
    <link rel="stylesheet" type="text/css" href="https://cdnjs.cloudflare.com/ajax/libs/swagger-ui/5.11.0/swagger-ui.css" />
    <style>
      html
      {
        box-sizing: border-box;
        overflow: -moz-scrollbars-vertical;
        overflow-y: scroll;
      }

      *,
      *:before,
      *:after
      {
        box-sizing: inherit;
      }

      body
      {
        margin:0;
        background: #fafafa;
      }
    </style>
  </head>

  <body>
    <div id="swagger-ui"></div>

    <script src="https://cdnjs.cloudflare.com/ajax/libs/swagger-ui/5.11.0/swagger-ui-bundle.js" charset="UTF-8"> </script>
    <script src="https://cdnjs.cloudflare.com/ajax/libs/swagger-ui/5.11.0/swagger-ui-standalone-preset.js" charset="UTF-8"> </script>
    <script>
    window.onload = function() {
      // Begin Swagger UI call region
      const ui = SwaggerUIBundle({
        url: "/api/docs/openapi.json",
        dom_id: '#swagger-ui',
        deepLinking: true,
        presets: [
          SwaggerUIBundle.presets.apis,
          SwaggerUIStandalonePreset
        ],
        plugins: [
          SwaggerUIBundle.plugins.DownloadUrl
        ],
        layout: "StandaloneLayout"
      });
      // End Swagger UI call region

      window.ui = ui;
    };
  </script>
  </body>
</html>
"#,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BooleanArray, Float64Array, Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use tempfile::TempDir;

    use crate::engine::{EngineConfig, MiracleEngine};

    #[tokio::test]
    async fn test_openapi_includes_why_nucleus_mcp_and_request_bodies() {
        let temp_dir = TempDir::new().unwrap();
        let engine = MiracleEngine::with_config(EngineConfig {
            data_dir: temp_dir.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("customer", DataType::Utf8, false),
            Field::new("amount", DataType::Float64, false),
            Field::new("paid", DataType::Boolean, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["alice", "bob"])),
                Arc::new(Float64Array::from(vec![42.5, 99.0])),
                Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("orders", Arc::new(table))
            .unwrap();

        let spec = build_openapi_spec(&engine).await;
        assert_eq!(spec["openapi"], "3.0.0");

        let paths = spec["paths"].as_object().expect("paths should be an object");
        for expected_path in [
            "/health",
            "/metrics",
            "/api/docs/openapi.json",
            "/api/v1/sql",
            "/api/v1/metadata",
            "/api/v1/logs/ingest",
            "/api/v1/quality/check",
            "/api/v1/agent/run",
            "/api/why/attention",
            "/api/why/entity/{id}",
            "/api/why/which",
            "/api/why/ontology",
            "/api/why/rebuild",
            "/nucleus/atoms",
            "/nucleus/atoms/{id}",
            "/nucleus/atoms/{id}/spin",
            "/nucleus/stream",
            "/nucleus/topology",
            "/mcp/tools",
            "/mcp/execute",
            "/api/v1/lineage",
            "/api/v1/lineage/{node_id}",
            "/api/v1/export/{table}",
            "/api/v1/presence",
            "/api/v1/pubsub/{channel}",
            "/events/table/{name}",
            "/api/v1/auto/tables/orders",
            "/api/v1/auto/tables/orders/schema",
            "/api/v1/auto/tables/orders/search",
        ] {
            assert!(
                paths.contains_key(expected_path),
                "OpenAPI paths missing expected route: {}",
                expected_path
            );
        }

        // Verify DocGenerator::to_openapi emits requestBody and response content.
        let sql_post = &spec["paths"]["/api/v1/sql"]["post"];
        assert!(
            sql_post["requestBody"].is_object(),
            "POST /api/v1/sql should emit requestBody"
        );
        assert_eq!(sql_post["requestBody"]["required"], true);
        assert_eq!(
            sql_post["requestBody"]["content"]["application/json"]["schema"]["properties"]["query"]
                ["type"],
            "string"
        );
        assert!(
            sql_post["responses"]["200"]["content"]["application/json"]["schema"].is_object(),
            "POST /api/v1/sql 200 response should emit content schema"
        );

        // Verify dynamic Auto-API schema registration under components.schemas.
        assert!(
            spec["components"]["schemas"]["orders"].is_object(),
            "components.schemas.orders should exist"
        );
        assert!(
            spec["components"]["schemas"]["orders"]["properties"]["id"].is_object(),
            "orders schema should include id property"
        );
        assert!(
            spec["components"]["securitySchemes"]["bearerAuth"].is_object(),
            "components.securitySchemes.bearerAuth should be preserved"
        );
    }

    #[tokio::test]
    async fn test_data_dictionary_and_erd_diagram_infer_foreign_keys() {
        let temp_dir = TempDir::new().unwrap();
        let engine = Arc::new(
            MiracleEngine::with_config(EngineConfig {
                data_dir: temp_dir.path().to_string_lossy().to_string(),
                ..Default::default()
            })
            .await
            .unwrap(),
        );

        let users_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let users_batch = RecordBatch::try_new(
            users_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["alice"])),
            ],
        )
        .unwrap();
        engine
            .ctx
            .register_table(
                "users",
                Arc::new(MemTable::try_new(users_schema, vec![vec![users_batch]]).unwrap()),
            )
            .unwrap();

        let orders_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("user_id", DataType::Int32, false),
        ]));
        let orders_batch = RecordBatch::try_new(
            orders_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![1])),
            ],
        )
        .unwrap();
        engine
            .ctx
            .register_table(
                "orders",
                Arc::new(MemTable::try_new(orders_schema, vec![vec![orders_batch]]).unwrap()),
            )
            .unwrap();

        let dict_resp = data_dictionary(Extension(Arc::clone(&engine)))
            .await
            .into_response();
        assert_eq!(dict_resp.status(), axum::http::StatusCode::OK);
        let dict_bytes = axum::body::to_bytes(dict_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let dict_json: Value = serde_json::from_slice(&dict_bytes).unwrap();
        assert_eq!(dict_json["table_count"], 2);
        assert_eq!(dict_json["relationship_count"], 1);
        assert_eq!(dict_json["relationships"][0]["from_table"], "orders");
        assert_eq!(dict_json["relationships"][0]["from_column"], "user_id");
        assert_eq!(dict_json["relationships"][0]["to_table"], "users");
        assert_eq!(dict_json["relationships"][0]["to_column"], "id");

        let erd_resp = erd_diagram(Extension(engine)).await.into_response();
        assert_eq!(erd_resp.status(), axum::http::StatusCode::OK);
        let ct = erd_resp
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(ct.starts_with("text/plain"));
        let erd_bytes = axum::body::to_bytes(erd_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let erd_text = String::from_utf8(erd_bytes.to_vec()).unwrap();
        assert!(erd_text.starts_with("erDiagram\n"));
        assert!(erd_text.contains("users ||--o{ orders : \"user_id\""));
    }

    #[tokio::test]
    async fn test_search_catalog_matches_tables_and_columns() {
        let temp_dir = TempDir::new().unwrap();
        let engine = Arc::new(
            MiracleEngine::with_config(EngineConfig {
                data_dir: temp_dir.path().to_string_lossy().to_string(),
                ..Default::default()
            })
            .await
            .unwrap(),
        );

        let users_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("email", DataType::Utf8, true),
        ]));
        let users_batch = RecordBatch::try_new(
            users_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some("alice@example.com")])),
            ],
        )
        .unwrap();
        engine
            .ctx
            .register_table(
                "users",
                Arc::new(MemTable::try_new(users_schema, vec![vec![users_batch]]).unwrap()),
            )
            .unwrap();

        let orders_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("user_id", DataType::Int32, false),
            Field::new("amount", DataType::Float64, true),
        ]));
        let orders_batch = RecordBatch::try_new(
            orders_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Float64Array::from(vec![Some(25.0)])),
            ],
        )
        .unwrap();
        engine
            .ctx
            .register_table(
                "orders",
                Arc::new(MemTable::try_new(orders_schema, vec![vec![orders_batch]]).unwrap()),
            )
            .unwrap();

        // Match by table name
        let table_resp = search_catalog(
            Extension(Arc::clone(&engine)),
            axum::extract::Query(CatalogSearchParams {
                q: Some("order".to_string()),
            }),
        )
        .await
        .into_response();
        assert_eq!(table_resp.status(), axum::http::StatusCode::OK);
        let table_bytes = axum::body::to_bytes(table_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let table_json: Value = serde_json::from_slice(&table_bytes).unwrap();
        assert_eq!(table_json["query"], "order");
        let table_matches = table_json["matches"].as_array().unwrap();
        assert_eq!(table_json["total"], table_matches.len());
        assert!(table_matches
            .iter()
            .any(|m| m["kind"] == "table" && m["table"] == "orders"));

        // Match by column name
        let col_resp = search_catalog(
            Extension(Arc::clone(&engine)),
            axum::extract::Query(CatalogSearchParams {
                q: Some("EMAIL".to_string()),
            }),
        )
        .await
        .into_response();
        assert_eq!(col_resp.status(), axum::http::StatusCode::OK);
        let col_bytes = axum::body::to_bytes(col_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let col_json: Value = serde_json::from_slice(&col_bytes).unwrap();
        assert_eq!(col_json["query"], "EMAIL");
        let col_matches = col_json["matches"].as_array().unwrap();
        assert_eq!(col_json["total"], 1);
        assert_eq!(col_matches[0]["kind"], "column");
        assert_eq!(col_matches[0]["table"], "users");
        assert_eq!(col_matches[0]["column"], "email");
        assert_eq!(col_matches[0]["nullable"], true);
        assert!(col_matches[0]["data_type"].is_string());

        // Match by data type
        let type_resp = search_catalog(
            Extension(engine),
            axum::extract::Query(CatalogSearchParams {
                q: Some("float64".to_string()),
            }),
        )
        .await
        .into_response();
        assert_eq!(type_resp.status(), axum::http::StatusCode::OK);
        let type_bytes = axum::body::to_bytes(type_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let type_json: Value = serde_json::from_slice(&type_bytes).unwrap();
        let type_matches = type_json["matches"].as_array().unwrap();
        assert_eq!(type_json["total"], 1);
        assert_eq!(type_matches[0]["kind"], "column");
        assert_eq!(type_matches[0]["table"], "orders");
        assert_eq!(type_matches[0]["column"], "amount");
    }
}
