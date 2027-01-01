//! API Layer - REST, GraphQL, WebSocket, and SSE
//!
//! Provides comprehensive API access to MiracleDb

pub mod analytics;
pub mod auto;
pub mod backup;
pub mod bulk_index;
pub mod dashboard;
pub mod dashboard_v2;
pub mod docs_api;
pub mod fulltext_index;
pub mod graphql;
pub mod import;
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
    let query_timing_ring = Arc::new(crate::observability::QueryTimingRing::new(500, 100));
    let query_cache = Arc::new(crate::cache::QueryCache::new(256));
    let intrusion_detector = Arc::new(crate::security::IntrusionDetector::new());
    let memory_budget = Arc::new(crate::pool::MemoryBudgetTracker::new(
        2 * 1024 * 1024 * 1024, // 2 GiB global query budget
        512 * 1024 * 1024,      // 512 MiB per-query limit
    ));
    let presence = Arc::new(crate::realtime::presence::PresenceSystem::new());
    let pubsub = Arc::new(crate::realtime::pubsub::PubSubBroker::new());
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
        // Web SQL IDE & Visual Query Builder
        .route("/ide", get(sql_ide_handler))
        .route("/builder", get(docs_api::visual_query_builder))
        // RLM Agent
        .route("/api/v1/agent/run", post(agent_run_handler))
        // REST API
        .nest("/api/v1", rest::routes())
        // Analytics, Financial, GDPR & Workflow APIs
        .nest("/api/v1", analytics::routes())
        // Multi-format Bulk Import & Schema Inference
        .nest("/api/v1", import::routes())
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
        .route("/api/docs/dictionary", get(docs_api::data_dictionary))
        .route("/api/docs/erd", get(docs_api::erd_diagram))
        .route("/api/docs", get(docs_api::swagger_ui))
        // Searchable Data Catalog
        .route("/api/v1/catalog/search", get(docs_api::search_catalog))
        // Hybrid SQL + Graph join & Observability status
        .route("/api/v1/graph/hybrid", post(graph_hybrid_join_handler))
        .route("/api/v1/observability/otel", get(otel_status_handler))
        .route("/api/v1/observability/queries", get(recent_queries_handler))
        .route("/api/v1/observability/replay", post(replay_query_handler))
        // CLI Support
        .route("/api/v1/sql", post(sql_handler))
        .route("/api/v1/metadata", get(metadata_handler))
        // Live causal signal endpoints (Logs + Quality -> Nucleus)
        .route("/api/v1/logs/ingest", post(log_ingest_handler))
        .route("/api/v1/quality/check", post(quality_check_handler))
        // Data Lineage API
        .route("/api/v1/lineage", get(lineage_graph_handler))
        .route("/api/v1/lineage/:node_id", get(lineage_node_handler))
        // Presence API
        .route(
            "/api/v1/presence",
            get(presence_list_handler).post(presence_update_handler),
        )
        .route(
            "/api/v1/presence/:user_id",
            get(presence_get_handler).delete(presence_remove_handler),
        )
        // Pub/Sub API
        .route(
            "/api/v1/pubsub/:channel",
            post(pubsub_publish_handler).get(pubsub_info_handler),
        )
        // Export API
        .route("/api/v1/export/:table", get(export_table_handler))
        // GraphQL
        .nest(
            "/graphql",
            graphql::routes_with_nucleus(engine.clone(), nucleus_system.clone()),
        )
        // WebSocket for CDC
        .route("/ws/events", get(websocket::handler))
        // Server-Sent Events
        .route("/events/stream", get(sse::handler))
        .route("/events/table/:name", get(sse::table_mutations))
        // Model Context Protocol (backed by live MiracleEngine + WhyWalk)
        .nest("/mcp", mcp::routes_with_state(mcp_state))
        // Admin Dashboard
        .nest("/admin", dashboard::routes(dashboard_state.clone()))
        .nest(
            "/admin/v2",
            dashboard_v2::routes(
                dashboard_state.clone(),
                nucleus_system.clone(),
                graph_db.clone(),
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
        .layer(Extension(graph_db))
        .layer(Extension(dashboard_state))
        .layer(Extension(query_timing_ring))
        .layer(Extension(query_cache))
        .layer(Extension(intrusion_detector))
        .layer(Extension(memory_budget))
        .layer(Extension(presence))
        .layer(axum::middleware::from_fn(middleware::compression_middleware))
        .layer(Extension(pubsub))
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

// --- Presence Endpoints ---

#[derive(serde::Deserialize)]
struct PresenceUpdateRequest {
    user_id: String,
    #[serde(default = "default_presence_metadata")]
    metadata: serde_json::Value,
    #[serde(default = "default_presence_ttl_secs")]
    ttl_secs: u64,
}

fn default_presence_metadata() -> serde_json::Value {
    serde_json::json!({})
}

fn default_presence_ttl_secs() -> u64 {
    60
}

async fn presence_list_handler(
    Extension(presence): Extension<Arc<crate::realtime::presence::PresenceSystem>>,
) -> axum::Json<serde_json::Value> {
    presence.evict_expired();
    let users = presence.online_users();
    axum::Json(serde_json::json!({
        "online_users": users,
        "count": users.len(),
    }))
}

async fn presence_update_handler(
    Extension(presence): Extension<Arc<crate::realtime::presence::PresenceSystem>>,
    axum::Json(req): axum::Json<PresenceUpdateRequest>,
) -> (axum::http::StatusCode, axum::Json<serde_json::Value>) {
    presence.heartbeat(&req.user_id, req.metadata, req.ttl_secs);
    (
        axum::http::StatusCode::OK,
        axum::Json(serde_json::json!({
            "user_id": req.user_id,
            "online": true,
            "ttl_secs": req.ttl_secs,
        })),
    )
}

async fn presence_get_handler(
    Extension(presence): Extension<Arc<crate::realtime::presence::PresenceSystem>>,
    axum::extract::Path(user_id): axum::extract::Path<String>,
) -> axum::Json<serde_json::Value> {
    let online = presence.is_online(&user_id);
    axum::Json(serde_json::json!({
        "user_id": user_id,
        "online": online,
    }))
}

async fn presence_remove_handler(
    Extension(presence): Extension<Arc<crate::realtime::presence::PresenceSystem>>,
    axum::extract::Path(user_id): axum::extract::Path<String>,
) -> axum::Json<serde_json::Value> {
    let was_online = presence.is_online(&user_id);
    // PresenceSystem does not expose a direct remove method; expire immediately and evict.
    presence.heartbeat(&user_id, serde_json::json!({}), 0);
    presence.evict_expired();
    axum::Json(serde_json::json!({
        "user_id": user_id,
        "removed": was_online,
    }))
}

// --- Pub/Sub Endpoints ---

#[derive(serde::Deserialize)]
struct PubSubPublishRequest {
    payload: serde_json::Value,
    #[serde(default)]
    sender: Option<String>,
}

async fn pubsub_publish_handler(
    Extension(pubsub): Extension<Arc<crate::realtime::pubsub::PubSubBroker>>,
    axum::extract::Path(channel): axum::extract::Path<String>,
    axum::Json(req): axum::Json<PubSubPublishRequest>,
) -> (axum::http::StatusCode, axum::Json<serde_json::Value>) {
    match pubsub.publish(&channel, req.payload, req.sender) {
        Ok(delivered) => (
            axum::http::StatusCode::OK,
            axum::Json(serde_json::json!({
                "channel": channel,
                "delivered": delivered,
            })),
        ),
        Err(err) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(serde_json::json!({
                "channel": channel,
                "error": err,
            })),
        ),
    }
}

async fn pubsub_info_handler(
    Extension(pubsub): Extension<Arc<crate::realtime::pubsub::PubSubBroker>>,
    axum::extract::Path(channel): axum::extract::Path<String>,
) -> axum::Json<serde_json::Value> {
    axum::Json(serde_json::json!({
        "channel": channel,
        "channel_count": pubsub.channel_count(),
    }))
}

// --- Table Export Endpoint ---

#[derive(serde::Deserialize)]
struct ExportQueryParams {
    #[serde(default = "default_export_format")]
    format: String,
}

fn default_export_format() -> String {
    "json".to_string()
}

fn arrow_batches_to_json_rows(
    batches: &[arrow::record_batch::RecordBatch],
) -> Vec<serde_json::Value> {
    use arrow::array::{
        BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
        LargeStringArray, StringArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
    };
    use arrow::datatypes::DataType;

    let mut rows = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        for row_idx in 0..batch.num_rows() {
            let mut row = serde_json::Map::with_capacity(batch.num_columns());
            for col_idx in 0..batch.num_columns() {
                let col_name = schema.field(col_idx).name().clone();
                let col = batch.column(col_idx).as_ref();
                let value = if col.is_null(row_idx) {
                    serde_json::Value::Null
                } else {
                    match col.data_type() {
                        DataType::Boolean => col
                            .as_any()
                            .downcast_ref::<BooleanArray>()
                            .map(|a| serde_json::Value::Bool(a.value(row_idx)))
                            .unwrap_or(serde_json::Value::Null),
                        DataType::Int8 => col
                            .as_any()
                            .downcast_ref::<Int8Array>()
                            .map(|a| serde_json::json!(a.value(row_idx)))
                            .unwrap_or(serde_json::Value::Null),
                        DataType::Int16 => col
                            .as_any()
                            .downcast_ref::<Int16Array>()
                            .map(|a| serde_json::json!(a.value(row_idx)))
                            .unwrap_or(serde_json::Value::Null),
                        DataType::Int32 => col
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .map(|a| serde_json::json!(a.value(row_idx)))
                            .unwrap_or(serde_json::Value::Null),
                        DataType::Int64 => col
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .map(|a| serde_json::json!(a.value(row_idx)))
                            .unwrap_or(serde_json::Value::Null),
                        DataType::UInt8 => col
                            .as_any()
                            .downcast_ref::<UInt8Array>()
                            .map(|a| serde_json::json!(a.value(row_idx)))
                            .unwrap_or(serde_json::Value::Null),
                        DataType::UInt16 => col
                            .as_any()
                            .downcast_ref::<UInt16Array>()
                            .map(|a| serde_json::json!(a.value(row_idx)))
                            .unwrap_or(serde_json::Value::Null),
                        DataType::UInt32 => col
                            .as_any()
                            .downcast_ref::<UInt32Array>()
                            .map(|a| serde_json::json!(a.value(row_idx)))
                            .unwrap_or(serde_json::Value::Null),
                        DataType::UInt64 => col
                            .as_any()
                            .downcast_ref::<UInt64Array>()
                            .map(|a| serde_json::json!(a.value(row_idx)))
                            .unwrap_or(serde_json::Value::Null),
                        DataType::Float32 => col
                            .as_any()
                            .downcast_ref::<Float32Array>()
                            .and_then(|a| serde_json::Number::from_f64(a.value(row_idx) as f64))
                            .map(serde_json::Value::Number)
                            .unwrap_or(serde_json::Value::Null),
                        DataType::Float64 => col
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .and_then(|a| serde_json::Number::from_f64(a.value(row_idx)))
                            .map(serde_json::Value::Number)
                            .unwrap_or(serde_json::Value::Null),
                        DataType::Utf8 => col
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .map(|a| serde_json::Value::String(a.value(row_idx).to_string()))
                            .unwrap_or(serde_json::Value::Null),
                        DataType::LargeUtf8 => col
                            .as_any()
                            .downcast_ref::<LargeStringArray>()
                            .map(|a| serde_json::Value::String(a.value(row_idx).to_string()))
                            .unwrap_or(serde_json::Value::Null),
                        _ => serde_json::Value::String(format!("{:?}", col.slice(row_idx, 1))),
                    }
                };
                row.insert(col_name, value);
            }
            rows.push(serde_json::Value::Object(row));
        }
    }
    rows
}

async fn export_table_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
    axum::extract::Path(table): axum::extract::Path<String>,
    axum::extract::Query(params): axum::extract::Query<ExportQueryParams>,
) -> axum::response::Response<axum::body::Body> {
    use crate::export::{export_table_to_bytes, ExportFormat};
    use axum::http::{header, StatusCode};
    use axum::response::IntoResponse;

    let format = match params.format.to_ascii_lowercase().as_str() {
        "csv" => ExportFormat::Csv,
        "json" => ExportFormat::Json,
        "jsonl" | "jsonlines" | "ndjson" => ExportFormat::JsonLines,
        "parquet" => ExportFormat::Parquet,
        other => {
            return (
                StatusCode::BAD_REQUEST,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::json!({
                    "error": format!("Unsupported export format '{}'; expected csv, json, jsonl, or parquet", other)
                })
                .to_string(),
            )
                .into_response();
        }
    };

    let tables = engine.list_tables().await;
    if !tables.iter().any(|t| t == &table) {
        return (
            StatusCode::NOT_FOUND,
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::json!({"error": format!("Table '{}' not found", table)}).to_string(),
        )
            .into_response();
    }

    match export_table_to_bytes(&engine, &table, format).await {
        Ok((bytes, content_type)) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, content_type)],
            bytes,
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::json!({"error": format!("Export failed: {}", e)}).to_string(),
        )
            .into_response(),
    }
}

#[derive(serde::Deserialize)]
struct HybridJoinRequest {
    sql: String,
    join_column: String,
    #[serde(default)]
    edge_type: Option<String>,
    #[serde(default = "default_hybrid_depth")]
    depth: usize,
}

fn default_hybrid_depth() -> usize {
    1
}

async fn graph_hybrid_join_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
    Extension(graph_db): Extension<Arc<GraphDb>>,
    axum::Json(req): axum::Json<HybridJoinRequest>,
) -> impl axum::response::IntoResponse {
    use axum::http::StatusCode;
    match graph_db
        .hybrid_sql_graph_join(
            &req.sql,
            &req.join_column,
            req.edge_type.as_deref(),
            req.depth,
            &engine,
        )
        .await
    {
        Ok(rows) => (
            StatusCode::OK,
            axum::Json(serde_json::json!({ "rows": rows, "count": rows.len() })),
        ),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({ "error": e })),
        ),
    }
}

async fn otel_status_handler() -> impl axum::response::IntoResponse {
    axum::Json(crate::observability::tracing::otel_status())
}

#[derive(serde::Deserialize)]
struct QueryTimingParams {
    #[serde(default = "default_timing_limit")]
    limit: usize,
    #[serde(default)]
    slow_only: bool,
}

fn default_timing_limit() -> usize {
    50
}

async fn recent_queries_handler(
    Extension(ring): Extension<Arc<crate::observability::QueryTimingRing>>,
    axum::extract::Query(params): axum::extract::Query<QueryTimingParams>,
) -> impl axum::response::IntoResponse {
    let entries = if params.slow_only {
        ring.slow_queries(params.limit).await
    } else {
        ring.recent(params.limit).await
    };
    axum::Json(serde_json::json!({
        "entries": entries,
        "total_recorded": ring.count().await,
    }))
}

#[derive(serde::Deserialize)]
struct ReplayQueryRequest {
    #[serde(default)]
    index: usize,
}

async fn replay_query_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
    Extension(ring): Extension<Arc<crate::observability::QueryTimingRing>>,
    body: Option<axum::Json<ReplayQueryRequest>>,
) -> impl axum::response::IntoResponse {
    use axum::http::StatusCode;
    let index = body.map(|b| b.index).unwrap_or(0);
    let recent = ring.recent(index + 1).await;
    let Some(entry) = recent.into_iter().nth(index) else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(serde_json::json!({
                "error": format!("No recorded query at index {}", index)
            })),
        );
    };
    let start = std::time::Instant::now();
    match engine.query(&entry.query).await {
        Ok(df) => match df.collect().await {
            Ok(batches) => {
                let row_count: usize = batches.iter().map(|b| b.num_rows()).sum();
                let replay_ms = start.elapsed().as_millis() as u64;
                (
                    StatusCode::OK,
                    axum::Json(serde_json::json!({
                        "query": entry.query,
                        "original_ms": entry.execution_time_ms,
                        "replay_ms": replay_ms,
                        "row_count": row_count,
                    })),
                )
            }
            Err(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                axum::Json(serde_json::json!({ "error": format!("Replay execution failed: {}", e) })),
            ),
        },
        Err(e) => (
            StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({ "error": format!("Replay query failed: {}", e) })),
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
