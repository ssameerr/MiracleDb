//! End-to-end dogfooding integration test exercising MiracleDb's differentiated
//! incident-investigation workflow:
//!
//! 1. Boot a real `MiracleEngine` in a temp directory with `NucleusSystem`,
//!    `GraphDb`, `LogEngine`, and `QualityEngine`.
//! 2. Register Arrow `MemTable`s for `customers` and `orders` (including a NULL
//!    and numeric-outlier anomaly).
//! 3. Add `GraphDb` nodes and `BOUGHT` edges connecting customers to orders.
//! 4. Ingest an anomalous error log via `LogEngine::ingest_with_nucleus` and run
//!    `QualityEngine::evaluate_and_signal` over live SQL rows so real causal
//!    signals (`CauseSource::Tantivy` and `CauseSource::Sql`) are emitted into
//!    `NucleusSystem`.
//! 5. Rebuild the `SharedKnowledgeGraph` from live schemas, SQL rows, Tantivy
//!    log documents, `NucleusSystem`, and `GraphDb`.
//! 6. Verify over real Axum routers (`tower::ServiceExt::oneshot`):
//!    - `GET /api/why/attention` returns high-spin causal atoms with
//!      `nucleus:{atom_id}` ids and `cause` explanations.
//!    - `GET /api/why/ontology` includes discovered types (`customers`,
//!      `orders`, `atom`, and `tantivy:logs`).
//!    - `POST /mcp/execute` runs live `query` and `why_attention` MCP tools.
//!    - `GraphDb::hybrid_sql_graph_join` joins SQL `orders` rows with graph
//!      neighbors accurately.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, Float64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use datafusion::datasource::MemTable;
use tower::ServiceExt;

use miracledb::api::auto::schema::discover_table_schema;
use miracledb::api::mcp::{self, McpState};
use miracledb::api::why::{
    self, AttentionListResponse, KnowledgeWalk, OntologyResponse, WhyState,
};
use miracledb::engine::{EngineConfig, MiracleEngine};
use miracledb::graph::GraphDb;
use miracledb::knowledge::{
    KnowledgeGraph, KnowledgeSnapshot, SharedKnowledgeGraph, SqlRowSnapshot, TantivyDocSnapshot,
};
use miracledb::logs::{LogEngine, LogEntry, LogLevel};
use miracledb::nucleus::{CauseSource, NucleusSystem};
use miracledb::quality::{QualityEngine, RuleType, ValidationRule};

async fn post_mcp_execute(
    app: &Router,
    tool: &str,
    parameters: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let payload = serde_json::json!({
        "tool": tool,
        "parameters": parameters,
    });
    let req = Request::builder()
        .method("POST")
        .uri("/mcp/execute")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&payload).unwrap()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    (status, body)
}

#[tokio::test]
async fn test_end_to_end_why_agent_workflow() {
    // 1. Boot real engine and subsystems in an isolated tempdir.
    let temp_dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(
        MiracleEngine::with_config(EngineConfig {
            data_dir: temp_dir.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    let nucleus = Arc::new(NucleusSystem::new());
    engine.attach_nucleus(nucleus.clone()).await;

    let graph_db = Arc::new(GraphDb::new());
    let logs_dir = temp_dir.path().join("logs");
    let log_engine = LogEngine::new(logs_dir.to_str().unwrap()).unwrap();
    let quality_engine = QualityEngine::new();

    // 2. Register real Arrow MemTables for `customers` and `orders`.
    let customers_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let customers_batch = RecordBatch::try_new(
        customers_schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["cust_1", "cust_2"])),
            Arc::new(StringArray::from(vec!["Acme Corp", "Globex Inc"])),
        ],
    )
    .unwrap();
    engine
        .ctx
        .register_table(
            "customers",
            Arc::new(MemTable::try_new(customers_schema, vec![vec![customers_batch]]).unwrap()),
        )
        .unwrap();

    // Include a NULL amount (o5) and an outlier amount (o6 = 5000.0), plus an
    // order referencing a customer absent from the graph (o5 -> cust_unknown).
    let orders_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("customer_id", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("amount", DataType::Float64, true),
    ]));
    let orders_batch = RecordBatch::try_new(
        orders_schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["o1", "o2", "o3", "o4", "o5", "o6"])),
            Arc::new(StringArray::from(vec![
                "cust_1",
                "cust_1",
                "cust_2",
                "cust_2",
                "cust_unknown",
                "cust_2",
            ])),
            Arc::new(StringArray::from(vec![
                "paid",
                "paid",
                "paid",
                "pending",
                "failed",
                "flagged",
            ])),
            Arc::new(Float64Array::from(vec![
                Some(120.0),
                Some(130.0),
                Some(125.0),
                Some(128.0),
                None,
                Some(5000.0),
            ])),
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

    // 3. Add GraphDb nodes and BOUGHT edges (customer -> BOUGHT -> order).
    graph_db
        .create_node("cust_1", vec!["Customer".to_string()], HashMap::new())
        .await;
    graph_db
        .create_node("cust_2", vec!["Customer".to_string()], HashMap::new())
        .await;
    for order_id in ["o1", "o2", "o3", "o4", "o6"] {
        graph_db
            .create_node(order_id, vec!["Order".to_string()], HashMap::new())
            .await;
    }
    graph_db
        .create_edge("cust_1", "o1", "BOUGHT", HashMap::new())
        .await
        .unwrap();
    graph_db
        .create_edge("cust_1", "o2", "BOUGHT", HashMap::new())
        .await
        .unwrap();
    graph_db
        .create_edge("cust_2", "o3", "BOUGHT", HashMap::new())
        .await
        .unwrap();
    graph_db
        .create_edge("cust_2", "o4", "BOUGHT", HashMap::new())
        .await
        .unwrap();
    graph_db
        .create_edge("cust_2", "o6", "BOUGHT", HashMap::new())
        .await
        .unwrap();

    // 4. Emit real causal Nucleus signals from LogEngine and QualityEngine.
    let now = chrono::Utc::now().timestamp();
    log_engine
        .ingest_with_nucleus(
            LogEntry {
                timestamp: now,
                level: LogLevel::Info,
                message: "checkout service healthy".to_string(),
                source: "orders-api".to_string(),
                metadata: serde_json::Value::Null,
            },
            Some(nucleus.as_ref()),
        )
        .await
        .unwrap();
    log_engine
        .ingest_with_nucleus(
            LogEntry {
                timestamp: now + 1,
                level: LogLevel::Error,
                message: "payment timeout for order o5".to_string(),
                source: "orders-api".to_string(),
                metadata: serde_json::Value::Null,
            },
            Some(nucleus.as_ref()),
        )
        .await
        .unwrap();

    // Extract live `orders.amount` values via SQL to feed QualityEngine.
    let amount_batches = engine
        .query("SELECT amount FROM orders ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut amount_strings = Vec::new();
    let mut amount_nums = Vec::new();
    for batch in &amount_batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for i in 0..col.len() {
            if col.is_null(i) {
                amount_strings.push(String::new());
            } else {
                let v = col.value(i);
                amount_strings.push(format!("{:.1}", v));
                amount_nums.push(v);
            }
        }
    }

    quality_engine
        .add_rule(ValidationRule {
            name: "valid_amount_range".to_string(),
            column: "amount".to_string(),
            rule_type: RuleType::Range {
                min: 0.0,
                max: 1000.0,
            },
            enabled: true,
        })
        .await;
    let quality_report = quality_engine
        .evaluate_and_signal(
            "orders",
            "amount",
            &amount_strings,
            Some(&amount_nums),
            0.9,
            nucleus.as_ref(),
        )
        .await;
    assert_eq!(quality_report.outlier_indices, vec![4]);
    assert!(quality_report.completeness < 0.9);
    assert_eq!(
        quality_report.signaled_atoms,
        vec![
            "signal:quality_rule:orders:amount:valid_amount_range".to_string(),
            "signal:quality_outlier:orders:amount".to_string(),
            "signal:quality_completeness:orders:amount".to_string(),
        ]
    );

    // 5. Rebuild SharedKnowledgeGraph from live schemas, rows, logs, Nucleus, and GraphDb.
    let customers_table_schema = discover_table_schema("customers", engine.as_ref())
        .await
        .unwrap();
    let orders_table_schema = discover_table_schema("orders", engine.as_ref())
        .await
        .unwrap();

    let log_docs: Vec<TantivyDocSnapshot> = log_engine
        .search("*", 10)
        .unwrap()
        .into_iter()
        .enumerate()
        .map(|(idx, entry)| TantivyDocSnapshot {
            index: "logs".to_string(),
            doc_id: format!("log_{}", idx),
            fields: serde_json::json!({
                "level": entry.level.to_string(),
                "source": entry.source,
                "message": entry.message,
                "timestamp": entry.timestamp,
            }),
        })
        .collect();

    let snapshot = KnowledgeSnapshot {
        schemas: vec![customers_table_schema, orders_table_schema],
        sql_rows: vec![
            SqlRowSnapshot {
                table: "customers".to_string(),
                id: "cust_1".to_string(),
                row: serde_json::json!({"id": "cust_1", "name": "Acme Corp"}),
            },
            SqlRowSnapshot {
                table: "orders".to_string(),
                id: "o5".to_string(),
                row: serde_json::json!({"id": "o5", "customer_id": "cust_unknown", "status": "failed", "amount": null}),
            },
            SqlRowSnapshot {
                table: "orders".to_string(),
                id: "o6".to_string(),
                row: serde_json::json!({"id": "o6", "customer_id": "cust_2", "status": "flagged", "amount": 5000.0}),
            },
        ],
        tantivy_docs: log_docs,
        ..KnowledgeSnapshot::default()
    };

    let mut rebuilt = KnowledgeGraph::new();
    rebuilt
        .rebuild_from(snapshot, Some(nucleus.as_ref()), Some(graph_db.as_ref()))
        .await;
    let shared_graph = SharedKnowledgeGraph::new(rebuilt);

    // 6. Mount real Axum routers for /api/why and /mcp.
    let walk = Arc::new(KnowledgeWalk::new(shared_graph.clone()));
    let why_state = WhyState::new(walk.clone()).with_live_graph(shared_graph.clone());
    let mcp_state = McpState::new(engine.clone())
        .with_why(walk)
        .with_live_graph(shared_graph.clone());
    let app = Router::new()
        .nest("/api/why", why::routes(why_state))
        .nest("/mcp", mcp::routes_with_state(mcp_state));

    // 6a. GET /api/why/attention surfaces high-spin causal atoms with `nucleus:{atom_id}` ids.
    let att_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/why/attention?min_spin=0.5")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(att_resp.status(), StatusCode::OK);
    let att_bytes = axum::body::to_bytes(att_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let attention: AttentionListResponse = serde_json::from_slice(&att_bytes).unwrap();
    assert_eq!(attention.items.len(), 4);
    assert_eq!(
        attention.items[0].which.id,
        "nucleus:signal:quality_rule:orders:amount:valid_amount_range"
    );

    let rule_card = attention
        .items
        .iter()
        .find(|item| {
            item.which.id == "nucleus:signal:quality_rule:orders:amount:valid_amount_range"
        })
        .expect("quality rule signal should appear in attention queue");
    let rule_cause = rule_card.why.cause.as_ref().unwrap();
    assert_eq!(rule_cause.source, CauseSource::Sql);
    assert_eq!(rule_cause.source_id.as_deref(), Some("sql:orders"));
    assert!(rule_cause.reason.contains("valid_amount_range"));

    let log_card = attention
        .items
        .iter()
        .find(|item| item.which.id == "nucleus:signal:log_error:orders-api")
        .expect("error log signal should appear in attention queue");
    let log_cause = log_card.why.cause.as_ref().unwrap();
    assert_eq!(log_cause.source, CauseSource::Tantivy);
    assert_eq!(log_cause.source_id.as_deref(), Some("logs:orders-api"));
    assert!(log_cause.reason.contains("payment timeout for order o5"));

    // 6b. GET /api/why/ontology includes discovered types (`orders`, `customers`, `atom`).
    let ont_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/why/ontology")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ont_resp.status(), StatusCode::OK);
    let ont_bytes = axum::body::to_bytes(ont_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let ont: OntologyResponse = serde_json::from_slice(&ont_bytes).unwrap();
    assert!(ont.live);
    let entity_type_names: Vec<&str> = ont
        .ontology
        .entity_types
        .iter()
        .map(|t| t.name.as_str())
        .collect();
    assert!(entity_type_names.contains(&"orders"));
    assert!(entity_type_names.contains(&"customers"));
    assert!(entity_type_names.contains(&"atom"));
    assert!(entity_type_names.contains(&"tantivy:logs"));

    // 6c. POST /mcp/execute runs live `query` and `why_attention` tools.
    let (sql_status, sql_body) = post_mcp_execute(
        &app,
        "query",
        serde_json::json!({
            "sql": "SELECT id, customer_id, status, amount FROM orders ORDER BY id"
        }),
    )
    .await;
    assert_eq!(sql_status, StatusCode::OK);
    assert_eq!(sql_body["row_count"], 6);
    let rows = sql_body["rows"].as_array().unwrap();
    assert_eq!(rows[4]["id"], "o5");
    assert!(rows[4]["amount"].is_null());
    assert_eq!(rows[5]["id"], "o6");
    assert_eq!(rows[5]["amount"], 5000.0);

    let (why_status, why_body) =
        post_mcp_execute(&app, "why_attention", serde_json::json!({"min_spin": 0.7})).await;
    assert_eq!(why_status, StatusCode::OK);
    let mcp_items = why_body["items"].as_array().unwrap();
    assert_eq!(mcp_items.len(), 4);
    assert!(mcp_items
        .iter()
        .any(|i| i["which"]["id"] == "nucleus:signal:log_error:orders-api"));
    assert!(mcp_items.iter().any(
        |i| i["which"]["id"] == "nucleus:signal:quality_rule:orders:amount:valid_amount_range"
    ));

    // 6d. GraphDb::hybrid_sql_graph_join joins SQL `orders` rows with BOUGHT graph neighbors.
    let joined = graph_db
        .hybrid_sql_graph_join(
            "SELECT id, customer_id, status, amount FROM orders ORDER BY id",
            "customer_id",
            Some("BOUGHT"),
            1,
            engine.as_ref(),
        )
        .await
        .unwrap();
    assert_eq!(joined.len(), 6);

    // Order o1 -> cust_1 -> BOUGHT neighbors [o1, o2].
    assert_eq!(joined[0]["row"]["id"], "o1");
    assert_eq!(joined[0]["node"]["id"], "cust_1");
    let mut cust1_neighbors: Vec<&str> = joined[0]["neighbors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["id"].as_str().unwrap())
        .collect();
    cust1_neighbors.sort();
    assert_eq!(cust1_neighbors, vec!["o1", "o2"]);

    // Order o6 (outlier) -> cust_2 -> BOUGHT neighbors [o3, o4, o6].
    assert_eq!(joined[5]["row"]["id"], "o6");
    assert_eq!(joined[5]["node"]["id"], "cust_2");
    let mut cust2_neighbors: Vec<&str> = joined[5]["neighbors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["id"].as_str().unwrap())
        .collect();
    cust2_neighbors.sort();
    assert_eq!(cust2_neighbors, vec!["o3", "o4", "o6"]);

    // Order o5 (NULL amount + missing customer node) -> null node, empty neighbors.
    assert_eq!(joined[4]["row"]["id"], "o5");
    assert!(joined[4]["row"]["amount"].is_null());
    assert!(joined[4]["node"].is_null());
    assert!(joined[4]["neighbors"].as_array().unwrap().is_empty());
}
