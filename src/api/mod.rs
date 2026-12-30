//! API Layer - REST, GraphQL, WebSocket, and SSE
//!
//! Provides comprehensive API access to MiracleDb

pub mod auto;
pub mod backup;
pub mod bulk_index;
pub mod dashboard;
pub mod dashboard_v2;
pub mod docs_api;
pub mod fulltext_index;
pub mod graphql;
pub mod mcp;
pub mod middleware;
#[cfg(feature = "nlp")]
pub mod ml;
pub mod notifications;
pub mod nucleus;
#[cfg(feature = "ml")]
pub mod onnx;
pub mod rest;
pub mod spatial;
pub mod sse;
pub mod udf;
pub mod vector_index;
pub mod websocket;
pub mod why;

use crate::engine::MiracleEngine;
use crate::fulltext::FullTextIndexManager;
use crate::graph::GraphDb;
use crate::knowledge::{KnowledgeRebuilder, SharedKnowledgeGraph};
use crate::logs::{LogEngine, LogEntry};
use crate::nucleus::NucleusSystem;
use crate::quality::QualityEngine;
use crate::vector::VectorIndexManager;
use axum::{
    routing::{get, post},
    Extension, Router,
};
use std::sync::Arc;
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;
use tracing::info;

/// Create the main API router
pub fn router(
    engine: Arc<MiracleEngine>,
    sse_manager: Arc<sse::SSEManager>,
    nucleus_system: Arc<NucleusSystem>,
    graph_db: Arc<GraphDb>,
    knowledge_graph: Option<SharedKnowledgeGraph>,
    knowledge_rebuilder: Option<Arc<dyn KnowledgeRebuilder>>,
    knowledge_refresh_tx: Option<tokio::sync::mpsc::Sender<()>>,
    rlm_agent: Arc<crate::rlm::RecursiveAgent>,
    security_mgr: Arc<crate::security::SecurityManager>,
    log_engine: Option<Arc<LogEngine>>,
    backup_api_state: Option<backup::BackupApiState>,
    vector_manager: Arc<VectorIndexManager>,
    fulltext_manager: Arc<FullTextIndexManager>,
    notification_manager: Arc<crate::notification::NotificationManager>,
) -> Router {
    let quality_engine = Arc::new(QualityEngine::new());
    let rate_limiter = Arc::new(middleware::RateLimiter::new(100, 60)); // 100 req per minute
    let dashboard_state = Arc::new(dashboard::DashboardState::new());

    // Initialize auto-generation registry
    let auto_registry = Arc::new(auto::ApiRegistry::new(engine.clone()));
    let auto_router = auto_registry.create_router();

    // Discover and register all tables at startup
    tokio::spawn(async move {
        if let Err(e) = auto_registry.discover_and_register_all().await {
            tracing::warn!("Failed to auto-register tables: {}", e);
        }
    });

    let mut app = Router::new()
        // Health check (Public, no rate limit?) - actually usually good to rate limit too, but skip auth
        .route("/health", get(health_check))
        // Web SQL IDE
        .route("/ide", get(sql_ide_handler))
        // RLM Agent
        .route("/api/v1/agent/run", post(agent_run_handler))
        // REST API
        .nest("/api/v1", rest::routes())
        // Spatial Index API
        .nest("/api/v1/spatial", spatial::routes())
        // Auto-Generated Table APIs (separate namespace to avoid conflicts)
        .nest("/api/v1/auto", auto_router)
        // WASM UDF Management
        .nest("/api/v1/udf", udf::udf_router(engine.clone()));

    // ML Model Management (conditional)
    #[cfg(feature = "nlp")]
    {
        app = app.nest("/api/v1/ml", ml::routes(engine.clone()));
    }

    // Backup & Recovery API (conditional)
    if let Some(backup_state) = backup_api_state {
        app = app.nest("/api/v1", backup::routes(backup_state));
    }

    // Vector Index Management API
    let vector_state = vector_index::VectorIndexState::new(vector_manager.clone());
    app = app.nest("/api/v1/vector/index", vector_index::routes(vector_state));

    // Full-Text Index Management API
    let mut fulltext_state = fulltext_index::FullTextIndexState::new(fulltext_manager.clone());
    if let Some(ref tx) = knowledge_refresh_tx {
        fulltext_state = fulltext_state.with_knowledge_refresh(tx.clone());
    }
    app = app.nest(
        "/api/v1/fulltext/index",
        fulltext_index::routes(fulltext_state),
    );

    // Bulk Indexing API
    let mut bulk_state = bulk_index::BulkIndexState::new(
        engine.clone(),
        vector_manager.clone(),
        fulltext_manager.clone(),
    );
    if let Some(ref tx) = knowledge_refresh_tx {
        bulk_state = bulk_state.with_knowledge_refresh(tx.clone());
    }
    app = app.nest("/api/v1/bulk", bulk_index::routes(bulk_state));

    // Notification API
    let notification_state = notifications::NotificationApiState::new(notification_manager);
    app = app.nest(
        "/api/v1/notifications",
        notifications::routes(notification_state),
    );

    // Why → Which → What → When → Where → How walk API
    let why_walk: Arc<dyn why::WhyWalk> = match &knowledge_graph {
        Some(graph) => Arc::new(why::KnowledgeWalk::new(graph.clone())),
        None => {
            info!("Mounting /api/why with FakeGraph demo fallback");
            Arc::new(why::FakeGraph::demo())
        }
    };
    let mut why_state = why::WhyState::new(why_walk.clone());
    if let Some(ref graph) = knowledge_graph {
        why_state = why_state.with_live_graph(graph.clone());
    }
    if let Some(rebuilder) = knowledge_rebuilder {
        why_state = why_state.with_rebuilder(rebuilder);
    }
    app = app.nest("/api/why", why::routes(why_state));

    // Real MCP endpoint backed by MiracleEngine + WhyWalk + SharedKnowledgeGraph
    let mut mcp_state = mcp::McpState::new(engine.clone()).with_why(why_walk);
    if let Some(ref graph) = knowledge_graph {
        mcp_state = mcp_state.with_live_graph(graph.clone());
    }

    app
        // Documentation
        .route("/api/docs/openapi.json", get(docs_api::openapi_json))
        .route("/api/docs", get(docs_api::swagger_ui))
        // CLI Support
        .route("/api/v1/sql", post(sql_handler))
        .route("/api/v1/metadata", get(metadata_handler))
        // Live causal signal endpoints (Logs + Quality -> Nucleus)
        .route("/api/v1/logs/ingest", post(log_ingest_handler))
        .route("/api/v1/quality/check", post(quality_check_handler))
        // Data Lineage API
        .route("/api/v1/lineage", get(lineage_graph_handler))
        .route("/api/v1/lineage/:node_id", get(lineage_node_handler))
        // GraphQL
        .nest("/graphql", graphql::routes(engine.clone()))
        // WebSocket for CDC
        .route("/ws/events", get(websocket::handler))
        // Server-Sent Events
        .route("/events/stream", get(sse::handler))
        // Model Context Protocol (backed by live MiracleEngine + WhyWalk)
        .nest("/mcp", mcp::routes_with_state(mcp_state))
        // Admin Dashboard
        .nest("/admin", dashboard::routes(dashboard_state.clone()))
        .nest(
            "/admin/v2",
            dashboard_v2::routes(
                dashboard_state,
                nucleus_system.clone(),
                graph_db,
                log_engine.clone(),
            ),
        )
        // Nucleus Reactive Data API
        .nest("/nucleus", nucleus::routes(nucleus_system.clone()))
        .layer(axum::middleware::from_fn(middleware::auth_middleware))
        // Timeout Layer (30s per request - prevents runaway queries)
        .layer(axum::middleware::from_fn(middleware::timeout_middleware))
        // Rate Limit Layer (Applied to all above)
        .layer(axum::middleware::from_fn(middleware::rate_limit_middleware))
        // Request ID tracking (for debugging and audit)
        .layer(axum::middleware::from_fn(middleware::request_id_middleware))
        // Metrics (Public)
        .route("/metrics", get(metrics_handler))
        // Global Extensions
        .layer(Extension(engine))
        .layer(Extension(sse_manager))
        .layer(Extension(nucleus_system))
        .layer(Extension(log_engine))
        .layer(Extension(quality_engine))
        .layer(Extension(rlm_agent))
        .layer(Extension(security_mgr))
        .layer(Extension(rate_limiter)) // Provide the rate limiter instance for extraction
        .layer(TraceLayer::new_for_http())
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods(Any)
                .allow_headers(Any),
        )
}

async fn health_check() -> &'static str {
    "OK"
}

async fn sql_ide_handler() -> axum::response::Response<axum::body::Body> {
    use axum::http::header;
    use axum::response::IntoResponse;
    let html = include_str!("sql_ide.html");
    ([(header::CONTENT_TYPE, "text/html; charset=utf-8")], html).into_response()
}

async fn metrics_handler() -> impl axum::response::IntoResponse {
    use axum::http::{header, StatusCode};

    let _ = crate::observability::metrics::MetricsCollector::register_default_metrics();

    // Prometheus-format metrics
    let mut output = String::new();
    output.push_str("# HELP miracledb_up MiracleDb is running\n");
    output.push_str("# TYPE miracledb_up gauge\n");
    output.push_str("miracledb_up 1\n");

    if let Ok(exported) = crate::observability::metrics::MetricsCollector::export_metrics() {
        if !exported.is_empty() {
            output.push_str(&exported);
        }
    }

    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        output,
    )
}

#[derive(serde::Deserialize)]
struct AgentRunRequest {
    goal: String,
}

async fn agent_run_handler(
    Extension(agent): Extension<Arc<crate::rlm::RecursiveAgent>>,
    axum::Json(req): axum::Json<AgentRunRequest>,
) -> axum::Json<serde_json::Value> {
    let result = agent.run(&req.goal).await;
    axum::Json(serde_json::json!({
        "status": "success",
        "result": result
    }))
}

// --- CLI Support Endpoints ---

#[derive(serde::Deserialize)]
pub struct SqlRequest {
    pub query: String,
}

#[derive(serde::Serialize)]
pub struct SqlResponse {
    pub status: String,
    pub data: Option<Vec<serde_json::Value>>,
    pub error: Option<String>,
}

async fn sql_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
    Extension(security_mgr): Extension<Arc<crate::security::SecurityManager>>,
    claims: Option<Extension<middleware::Claims>>,
    axum::Json(req): axum::Json<SqlRequest>,
) -> axum::Json<SqlResponse> {
    info!("Executing SQL via API: {}", req.query);

    // 1. RBAC Check
    let user_id = claims
        .map(|Extension(c)| c.sub.clone())
        .unwrap_or_else(|| "anonymous".to_string());

    // Check permission - "database" resource, Execute action
    if !security_mgr
        .check_access(&user_id, "database", crate::security::Action::Execute)
        .await
    {
        return axum::Json(SqlResponse {
            status: "error".to_string(),
            data: None,
            error: Some("Access denied".to_string()),
        });
    }

    // 2. Execution
    match engine.query(&req.query).await {
        Ok(df) => {
            // 3. Format Response
            // Collect results
            match df.collect().await {
                Ok(batches) => {
                    let mut rows = Vec::new();
                    for batch in batches {
                        for row_idx in 0..batch.num_rows() {
                            let mut row = serde_json::Map::new();
                            let schema = batch.schema();
                            for col_idx in 0..batch.num_columns() {
                                let col_name = schema.field(col_idx).name();
                                let val_str = format!("{:?}", batch.column(col_idx));
                                // Simplified value extraction (debug format usually includes surrounding 'StringArray' etc,
                                // strictly we should map arrow types to json types properly.
                                // For MVP: Using debug format is readable enough for CLI but not perfect JSON.)
                                row.insert(col_name.clone(), serde_json::Value::String(val_str));
                            }
                            rows.push(serde_json::Value::Object(row));
                        }
                    }

                    axum::Json(SqlResponse {
                        status: "success".to_string(),
                        data: Some(rows),
                        error: None,
                    })
                }
                Err(e) => axum::Json(SqlResponse {
                    status: "error".to_string(),
                    data: None,
                    error: Some(format!("Execution failed: {}", e)),
                }),
            }
        }
        Err(e) => axum::Json(SqlResponse {
            status: "error".to_string(),
            data: None,
            error: Some(format!("Query error: {}", e)),
        }),
    }
}

#[derive(serde::Serialize)]
pub struct MetadataResponse {
    pub tables: Vec<String>,
    pub columns: Vec<String>, // Simplified for now
}

async fn metadata_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
) -> axum::Json<MetadataResponse> {
    // Get real tables from engine
    let tables = engine.list_tables().await;

    // Collect columns from all tables (for autocompletion)
    let mut all_columns = std::collections::HashSet::new();
    for table_name in &tables {
        // Get schema from table provider to extract column names
        if let Some(schema) = engine.get_table_schema(table_name).await {
            for field in schema.fields() {
                all_columns.insert(field.name().clone());
            }
        }
    }

    // If no columns found, provide common defaults for CLI usability
    let columns: Vec<String> = if all_columns.is_empty() {
        vec![
            "id".to_string(),
            "name".to_string(),
            "created_at".to_string(),
            "status".to_string(),
        ]
    } else {
        all_columns.into_iter().collect()
    };

    axum::Json(MetadataResponse { tables, columns })
}

// --- Causal Signal Endpoints (Logs + Quality -> Nucleus) ---

#[derive(serde::Deserialize)]
struct LogIngestRequest {
    entry: LogEntry,
    #[serde(default)]
    detect_anomalies: bool,
    #[serde(default = "default_anomaly_window")]
    window_size: usize,
}

fn default_anomaly_window() -> usize {
    50
}

async fn log_ingest_handler(
    Extension(log_engine): Extension<Option<Arc<LogEngine>>>,
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    axum::Json(req): axum::Json<LogIngestRequest>,
) -> (axum::http::StatusCode, axum::Json<serde_json::Value>) {
    let Some(engine) = log_engine else {
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({"error": "log engine not initialized"})),
        );
    };

    if let Err(err) = engine
        .ingest_with_nucleus(req.entry, Some(nucleus.as_ref()))
        .await
    {
        return (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(serde_json::json!({"error": err})),
        );
    }

    let anomalies_detected = if req.detect_anomalies {
        engine
            .detect_and_signal_anomalies(req.window_size, nucleus.as_ref())
            .await
            .len()
    } else {
        0
    };

    (
        axum::http::StatusCode::OK,
        axum::Json(serde_json::json!({
            "status": "ingested",
            "anomalies_detected": anomalies_detected
        })),
    )
}

#[derive(serde::Deserialize)]
struct QualityCheckRequest {
    table: String,
    column: String,
    values: Vec<String>,
    #[serde(default)]
    numeric_values: Option<Vec<f64>>,
    #[serde(default = "default_min_completeness")]
    min_completeness: f64,
}

fn default_min_completeness() -> f64 {
    0.95
}

async fn quality_check_handler(
    Extension(quality): Extension<Arc<QualityEngine>>,
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    axum::Json(req): axum::Json<QualityCheckRequest>,
) -> axum::Json<crate::quality::QualityReport> {
    let report = quality
        .evaluate_and_signal(
            &req.table,
            &req.column,
            &req.values,
            req.numeric_values.as_deref(),
            req.min_completeness,
            nucleus.as_ref(),
        )
        .await;
    axum::Json(report)
}

// --- Data Lineage Endpoints ---

async fn lineage_graph_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
) -> (axum::http::StatusCode, axum::Json<serde_json::Value>) {
    let lineage = engine.lineage.read().await.clone();
    match lineage {
        Some(mgr) => {
            let graph = mgr.get_graph().await;
            (
                axum::http::StatusCode::OK,
                axum::Json(serde_json::json!(graph)),
            )
        }
        None => (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({"error": "lineage manager not attached"})),
        ),
    }
}

async fn lineage_node_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
    axum::extract::Path(node_id): axum::extract::Path<String>,
) -> (axum::http::StatusCode, axum::Json<serde_json::Value>) {
    let lineage = engine.lineage.read().await.clone();
    match lineage {
        Some(mgr) => {
            let upstream = mgr.get_upstream(&node_id).await;
            let downstream = mgr.get_downstream(&node_id).await;
            let impact = mgr.impact_analysis(&node_id).await;
            (
                axum::http::StatusCode::OK,
                axum::Json(serde_json::json!({
                    "node_id": node_id,
                    "upstream": upstream,
                    "downstream": downstream,
                    "impact": impact,
                })),
            )
        }
        None => (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({"error": "lineage manager not attached"})),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{header, Request, StatusCode};
    use tower::ServiceExt;

    #[tokio::test]
    async fn test_metrics_handler_exports_prometheus_registry() {
        crate::observability::metrics::MetricsCollector::register_default_metrics().unwrap();
        crate::observability::metrics::TRANSACTIONS_STARTED.inc();

        let app = Router::new().route("/metrics", get(metrics_handler));
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            content_type.contains("text/plain"),
            "expected text/plain content-type, got: {}",
            content_type
        );

        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8(bytes.to_vec()).unwrap();

        assert!(
            body.contains("miracledb_up 1"),
            "expected miracledb_up 1 in metrics body, got:\n{}",
            body
        );
        assert!(
            body.contains("miracledb_transactions_started_total"),
            "expected real Prometheus registry metrics in body, got:\n{}",
            body
        );
    }
}
