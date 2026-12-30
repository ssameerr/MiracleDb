//! Model Context Protocol - LLM tool-use interface

use std::sync::Arc;

use arrow::array::{
    Array, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    LargeStringArray, StringArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use axum::{
    extract::Extension,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};

use crate::api::why::WhyWalk;
use crate::engine::MiracleEngine;
use crate::knowledge::{Ontology, SharedKnowledgeGraph};

/// A public MCP tool descriptor returned to LLM clients.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpTool {
    pub name: String,
    pub description: String,
    pub parameters: serde_json::Value,
}

/// An MCP request from an LLM client.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpRequest {
    pub tool: String,
    pub parameters: serde_json::Value,
    /// Optional caller session / request ID.
    pub request_id: Option<String>,
}

/// An MCP response returned to an LLM client.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpResponse {
    pub request_id: Option<String>,
    pub result: Option<serde_json::Value>,
    pub error: Option<String>,
}

impl McpResponse {
    pub fn ok(request_id: Option<String>, result: serde_json::Value) -> Self {
        Self {
            request_id,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(request_id: Option<String>, message: impl Into<String>) -> Self {
        Self {
            request_id,
            result: None,
            error: Some(message.into()),
        }
    }

    pub fn is_ok(&self) -> bool {
        self.error.is_none()
    }
}

/// The MCP server — manages tool registration and dispatches requests.
pub struct McpServer {
    tools: Vec<McpTool>,
}

impl McpServer {
    pub fn new() -> Self {
        Self { tools: Vec::new() }
    }

    /// Register a tool.
    pub fn register_tool(&mut self, tool: McpTool) {
        self.tools.push(tool);
    }

    /// List registered tools.
    pub fn list_tools(&self) -> &[McpTool] {
        &self.tools
    }

    /// Execute a request by tool name.
    pub fn execute(&self, req: McpRequest) -> McpResponse {
        if self.tools.iter().any(|t| t.name == req.tool) {
            McpResponse::ok(
                req.request_id,
                serde_json::json!({"status": "executed", "tool": req.tool}),
            )
        } else {
            McpResponse::err(req.request_id, format!("Unknown tool: {}", req.tool))
        }
    }
}

impl Default for McpServer {
    fn default() -> Self {
        Self::new()
    }
}

/// Shared runtime state for live MCP tool execution.
#[derive(Clone)]
pub struct McpState {
    pub engine: Arc<MiracleEngine>,
    pub why: Option<Arc<dyn WhyWalk>>,
    pub live_graph: Option<SharedKnowledgeGraph>,
}

impl McpState {
    pub fn new(engine: Arc<MiracleEngine>) -> Self {
        Self {
            engine,
            why: None,
            live_graph: None,
        }
    }

    pub fn with_why(mut self, walk: Arc<dyn WhyWalk>) -> Self {
        self.why = Some(walk);
        self
    }

    pub fn with_live_graph(mut self, graph: SharedKnowledgeGraph) -> Self {
        self.live_graph = Some(graph);
        self
    }
}

/// No-engine fallback router kept for callers that do not mount [`McpState`].
pub fn routes() -> Router {
    Router::new()
        .route("/tools", get(list_tools_handler).post(list_tools_handler))
        .route("/execute", post(execute_tool_fallback))
}

/// Live MCP router backed by [`MiracleEngine`], optional [`WhyWalk`], and optional [`SharedKnowledgeGraph`].
pub fn routes_with_state(state: McpState) -> Router {
    Router::new()
        .route("/tools", get(list_tools_handler).post(list_tools_handler))
        .route("/execute", post(execute_tool_handler))
        .layer(Extension(state))
}

fn mcp_tools() -> Vec<McpTool> {
    vec![
        McpTool {
            name: "query".to_string(),
            description: "Execute a SQL query".to_string(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "sql": {"type": "string", "description": "SQL query to execute"}
                },
                "required": ["sql"]
            }),
        },
        McpTool {
            name: "list_tables".to_string(),
            description: "List all tables".to_string(),
            parameters: serde_json::json!({"type": "object", "properties": {}}),
        },
        McpTool {
            name: "describe_table".to_string(),
            description: "Get table schema".to_string(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "table": {"type": "string", "description": "Table name"}
                },
                "required": ["table"]
            }),
        },
        McpTool {
            name: "why_attention".to_string(),
            description: "List high-spin entities needing attention (Why -> Which -> What -> When -> Where)".to_string(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "min_spin": {"type": "number", "description": "Minimum spin threshold (default 0.5)"}
                }
            }),
        },
        McpTool {
            name: "why_entity".to_string(),
            description: "Get the full Why -> Which -> What -> When -> Where -> How walk card for an entity".to_string(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Store-qualified entity id (e.g. nucleus:atom-1)"}
                },
                "required": ["id"]
            }),
        },
        McpTool {
            name: "why_which".to_string(),
            description: "Find similar entities using hash-384 similarity".to_string(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "text": {"type": "string", "description": "Query text for similarity search"},
                    "k": {"type": "integer", "description": "Maximum number of hits to return (default 5)"}
                },
                "required": ["text"]
            }),
        },
        McpTool {
            name: "why_ontology".to_string(),
            description: "Get the inferred ontology and live knowledge graph statistics".to_string(),
            parameters: serde_json::json!({"type": "object", "properties": {}}),
        },
    ]
}

async fn list_tools_handler() -> Json<Vec<McpTool>> {
    Json(mcp_tools())
}

#[derive(Deserialize)]
struct ToolExecution {
    tool: String,
    #[serde(default)]
    parameters: serde_json::Value,
}

async fn execute_tool_fallback(
    Json(req): Json<ToolExecution>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    match req.tool.as_str() {
        "query" => {
            let sql = req
                .parameters
                .get("sql")
                .and_then(|v| v.as_str())
                .ok_or((StatusCode::BAD_REQUEST, "Missing sql parameter".to_string()))?;
            Ok(Json(
                serde_json::json!({"result": format!("Executed: {}", sql)}),
            ))
        }
        "list_tables" => Ok(Json(serde_json::json!({"tables": ["users", "orders"]}))),
        "describe_table" => Ok(Json(serde_json::json!({"schema": {}}))),
        "why_attention" | "why_entity" | "why_which" | "why_ontology" => Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "Why walk service is not configured".to_string(),
        )),
        _ => Err((StatusCode::NOT_FOUND, format!("Unknown tool: {}", req.tool))),
    }
}

async fn execute_tool_handler(
    Extension(state): Extension<McpState>,
    Json(req): Json<ToolExecution>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    match req.tool.as_str() {
        "query" => {
            let sql = req
                .parameters
                .get("sql")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .ok_or((
                    StatusCode::BAD_REQUEST,
                    "Missing required parameter: sql".to_string(),
                ))?;

            let df = state
                .engine
                .query(sql)
                .await
                .map_err(|e| (StatusCode::BAD_REQUEST, format!("Query failed: {}", e)))?;
            let batches = df.collect().await.map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to collect query results: {}", e),
                )
            })?;
            let rows = batches_to_json(&batches);
            let row_count = rows.len();
            Ok(Json(serde_json::json!({
                "rows": rows,
                "row_count": row_count,
            })))
        }
        "list_tables" => {
            let mut tables = state.engine.list_tables().await;
            tables.sort();
            Ok(Json(serde_json::json!({ "tables": tables })))
        }
        "describe_table" => {
            let table = req
                .parameters
                .get("table")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .ok_or((
                    StatusCode::BAD_REQUEST,
                    "Missing required parameter: table".to_string(),
                ))?;

            let schema =
                crate::api::auto::schema::discover_table_schema(table, state.engine.as_ref())
                    .await
                    .map_err(|e| (StatusCode::NOT_FOUND, e.to_string()))?;
            let value = serde_json::to_value(schema).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to serialize table schema: {}", e),
                )
            })?;
            Ok(Json(value))
        }
        "why_attention" => {
            let why = state.why.as_ref().ok_or((
                StatusCode::SERVICE_UNAVAILABLE,
                "Why walk service is not configured".to_string(),
            ))?;
            let min_spin = match req.parameters.get("min_spin") {
                None | Some(serde_json::Value::Null) => 0.5,
                Some(v) => v.as_f64().ok_or((
                    StatusCode::BAD_REQUEST,
                    "Parameter 'min_spin' must be a number".to_string(),
                ))?,
            };
            let items = why.attention(min_spin).await;
            Ok(Json(serde_json::json!({
                "items": items,
                "min_spin": min_spin,
            })))
        }
        "why_entity" => {
            let why = state.why.as_ref().ok_or((
                StatusCode::SERVICE_UNAVAILABLE,
                "Why walk service is not configured".to_string(),
            ))?;
            let id = req
                .parameters
                .get("id")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .ok_or((
                    StatusCode::BAD_REQUEST,
                    "Missing required parameter: id".to_string(),
                ))?;
            let card = why
                .entity(id)
                .await
                .ok_or_else(|| (StatusCode::NOT_FOUND, format!("Entity '{}' not found", id)))?;
            let value = serde_json::to_value(card).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to serialize entity walk card: {}", e),
                )
            })?;
            Ok(Json(value))
        }
        "why_which" => {
            let why = state.why.as_ref().ok_or((
                StatusCode::SERVICE_UNAVAILABLE,
                "Why walk service is not configured".to_string(),
            ))?;
            let text = req
                .parameters
                .get("text")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .ok_or((
                    StatusCode::BAD_REQUEST,
                    "Missing required parameter: text".to_string(),
                ))?;
            let k = match req.parameters.get("k") {
                None | Some(serde_json::Value::Null) => 5usize,
                Some(v) => {
                    let parsed = v.as_u64().ok_or((
                        StatusCode::BAD_REQUEST,
                        "Parameter 'k' must be a non-negative integer".to_string(),
                    ))? as usize;
                    if parsed == 0 {
                        5
                    } else {
                        parsed
                    }
                }
            };
            let hits = why.which_similar(text, k).await;
            Ok(Json(serde_json::json!({
                "hits": hits,
                "query": text,
                "k": k,
            })))
        }
        "why_ontology" => {
            if let Some(graph) = &state.live_graph {
                let ontology = graph.ontology().await;
                let stats = graph.stats().await;
                Ok(Json(serde_json::json!({
                    "ontology": ontology,
                    "stats": stats,
                })))
            } else if state.why.is_some() {
                Ok(Json(serde_json::json!({
                    "ontology": Ontology::default(),
                    "live": false,
                })))
            } else {
                Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Why walk service is not configured".to_string(),
                ))
            }
        }
        _ => Err((StatusCode::NOT_FOUND, format!("Unknown tool: {}", req.tool))),
    }
}

fn batches_to_json(batches: &[RecordBatch]) -> Vec<serde_json::Value> {
    let mut rows = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        for row_idx in 0..batch.num_rows() {
            let mut row = serde_json::Map::with_capacity(batch.num_columns());
            for col_idx in 0..batch.num_columns() {
                let col_name = schema.field(col_idx).name().clone();
                let value = arrow_value_to_json(batch.column(col_idx).as_ref(), row_idx);
                row.insert(col_name, value);
            }
            rows.push(serde_json::Value::Object(row));
        }
    }
    rows
}

fn arrow_value_to_json(col: &dyn Array, row: usize) -> serde_json::Value {
    if col.is_null(row) {
        return serde_json::Value::Null;
    }

    match col.data_type() {
        DataType::Boolean => col
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|arr| serde_json::Value::Bool(arr.value(row)))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::Int8 => col
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|arr| serde_json::json!(arr.value(row)))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::Int16 => col
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|arr| serde_json::json!(arr.value(row)))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|arr| serde_json::json!(arr.value(row)))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|arr| serde_json::json!(arr.value(row)))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::UInt8 => col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|arr| serde_json::json!(arr.value(row)))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::UInt16 => col
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|arr| serde_json::json!(arr.value(row)))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::UInt32 => col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|arr| serde_json::json!(arr.value(row)))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|arr| serde_json::json!(arr.value(row)))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::Float32 => col
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|arr| {
                serde_json::Number::from_f64(arr.value(row) as f64)
                    .map(serde_json::Value::Number)
                    .unwrap_or(serde_json::Value::Null)
            })
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|arr| {
                serde_json::Number::from_f64(arr.value(row))
                    .map(serde_json::Value::Number)
                    .unwrap_or(serde_json::Value::Null)
            })
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|arr| serde_json::Value::String(arr.value(row).to_string()))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        DataType::LargeUtf8 => col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|arr| serde_json::Value::String(arr.value(row).to_string()))
            .unwrap_or_else(|| serde_json::Value::String(format!("{:?}", col.slice(row, 1)))),
        _ => serde_json::Value::String(format!("{:?}", col.slice(row, 1))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mcp_server_register_and_list_tools() {
        let mut server = McpServer::new();
        server.register_tool(McpTool {
            name: "query".to_string(),
            description: "Execute SQL".to_string(),
            parameters: serde_json::json!({}),
        });
        assert_eq!(server.list_tools().len(), 1);
        assert_eq!(server.list_tools()[0].name, "query");
    }

    #[test]
    fn test_mcp_execute_known_tool() {
        let mut server = McpServer::new();
        server.register_tool(McpTool {
            name: "list_tables".to_string(),
            description: "List tables".to_string(),
            parameters: serde_json::json!({}),
        });
        let resp = server.execute(McpRequest {
            tool: "list_tables".to_string(),
            parameters: serde_json::json!({}),
            request_id: Some("req-1".to_string()),
        });
        assert!(resp.is_ok());
        assert_eq!(resp.request_id, Some("req-1".to_string()));
    }

    #[test]
    fn test_mcp_execute_unknown_tool_returns_error() {
        let server = McpServer::new();
        let resp = server.execute(McpRequest {
            tool: "nonexistent".to_string(),
            parameters: serde_json::json!({}),
            request_id: None,
        });
        assert!(!resp.is_ok());
        assert!(resp.error.unwrap().contains("nonexistent"));
    }

    #[test]
    fn test_mcp_response_ok_and_err() {
        let ok = McpResponse::ok(None, serde_json::json!({"rows": []}));
        assert!(ok.is_ok());

        let err = McpResponse::err(Some("id-1".to_string()), "oops");
        assert!(!err.is_ok());
        assert_eq!(err.request_id, Some("id-1".to_string()));
    }

    async fn post_execute(
        app: &Router,
        tool: &str,
        parameters: serde_json::Value,
    ) -> (StatusCode, axum::body::Bytes) {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;

        let payload = serde_json::json!({
            "tool": tool,
            "parameters": parameters,
        });
        let req = Request::builder()
            .method("POST")
            .uri("/execute")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&payload).unwrap()))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, bytes)
    }

    #[tokio::test]
    async fn test_mcp_live_list_tables_and_query() {
        use arrow::datatypes::{Field, Schema as ArrowSchema};
        use axum::body::Body;
        use axum::http::Request;
        use datafusion::datasource::MemTable;
        use tempfile::TempDir;
        use tower::ServiceExt;

        use crate::engine::EngineConfig;

        let temp_dir = TempDir::new().unwrap();
        let engine = Arc::new(
            MiracleEngine::with_config(EngineConfig {
                data_dir: temp_dir.path().to_string_lossy().to_string(),
                ..Default::default()
            })
            .await
            .unwrap(),
        );

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("active", DataType::Boolean, false),
            Field::new("score", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["alpha", "beta"])),
                Arc::new(BooleanArray::from(vec![true, false])),
                Arc::new(Float64Array::from(vec![Some(9.5), None])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("widgets", Arc::new(table))
            .unwrap();

        let app = routes_with_state(McpState::new(engine));

        // GET /tools exposes all 7 MCP tools.
        let tools_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/tools")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tools_resp.status(), StatusCode::OK);
        let tools_bytes = axum::body::to_bytes(tools_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let tools: Vec<McpTool> = serde_json::from_slice(&tools_bytes).unwrap();
        let tool_names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(
            tool_names,
            vec![
                "query",
                "list_tables",
                "describe_table",
                "why_attention",
                "why_entity",
                "why_which",
                "why_ontology",
            ]
        );

        // list_tables returns the registered MemTable.
        let (status, body) = post_execute(&app, "list_tables", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK);
        let list_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let tables = list_json["tables"].as_array().unwrap();
        assert!(tables.iter().any(|t| t == "widgets"));

        // describe_table returns discovered TableSchema JSON.
        let (status, body) =
            post_execute(&app, "describe_table", serde_json::json!({"table": "widgets"})).await;
        assert_eq!(status, StatusCode::OK);
        let desc_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(desc_json["table_name"], "widgets");
        let cols = desc_json["columns"].as_array().unwrap();
        assert_eq!(cols.len(), 4);
        assert_eq!(cols[0]["name"], "id");
        assert_eq!(cols[1]["name"], "name");

        // describe_table returns 404 for unknown table.
        let (status, _) = post_execute(
            &app,
            "describe_table",
            serde_json::json!({"table": "no_such_table"}),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // query executes real SQL and returns JSON row objects.
        let (status, body) = post_execute(
            &app,
            "query",
            serde_json::json!({"sql": "SELECT id, name, active, score FROM widgets ORDER BY id"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let query_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(query_json["row_count"], 2);
        let rows = query_json["rows"].as_array().unwrap();
        assert_eq!(rows[0]["id"], 1);
        assert_eq!(rows[0]["name"], "alpha");
        assert_eq!(rows[0]["active"], true);
        assert_eq!(rows[0]["score"], 9.5);
        assert_eq!(rows[1]["id"], 2);
        assert_eq!(rows[1]["name"], "beta");
        assert_eq!(rows[1]["active"], false);
        assert!(rows[1]["score"].is_null());

        // Missing required parameter -> 400.
        let (status, _) = post_execute(&app, "query", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Unknown tool -> 404.
        let (status, _) = post_execute(&app, "does_not_exist", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // Calling a why_* tool when state.why is None -> 503.
        let (status, _) = post_execute(&app, "why_attention", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn test_mcp_live_why_tools() {
        use std::collections::HashMap;
        use tempfile::TempDir;

        use crate::api::why::KnowledgeWalk;
        use crate::engine::EngineConfig;
        use crate::knowledge::{KnowledgeGraph, KnowledgeSnapshot};
        use crate::nucleus::{Atom, Cause, CauseSource};

        let temp_dir = TempDir::new().unwrap();
        let engine = Arc::new(
            MiracleEngine::with_config(EngineConfig {
                data_dir: temp_dir.path().to_string_lossy().to_string(),
                ..Default::default()
            })
            .await
            .unwrap(),
        );

        let snapshot = KnowledgeSnapshot {
            atoms: vec![
                Atom {
                    id: "alert-1".to_string(),
                    nucleus: serde_json::json!({
                        "label": "Payment Anomaly",
                        "summary": "fraud spike on card payments"
                    }),
                    electrons: vec!["alert-2".to_string()],
                    spin: 0.92,
                    version: 1,
                    last_updated: 1_700_000_000,
                    metadata: HashMap::new(),
                    last_cause: Some(
                        Cause::new(CauseSource::Sql, "payment anomaly detected")
                            .with_source_id("orders:42"),
                    ),
                },
                Atom {
                    id: "alert-2".to_string(),
                    nucleus: serde_json::json!({
                        "label": "Routine Audit",
                        "summary": "nightly inventory reconciliation"
                    }),
                    electrons: vec![],
                    spin: 0.1,
                    version: 1,
                    last_updated: 1_700_000_001,
                    metadata: HashMap::new(),
                    last_cause: Some(
                        Cause::new(CauseSource::Nucleus, "scheduled check")
                            .with_source_id("audit:1"),
                    ),
                },
            ],
            ..KnowledgeSnapshot::default()
        };

        let shared_graph = SharedKnowledgeGraph::new(KnowledgeGraph::project(&snapshot));
        let walk = Arc::new(KnowledgeWalk::new(shared_graph.clone()));
        let state = McpState::new(engine)
            .with_why(walk)
            .with_live_graph(shared_graph);
        let app = routes_with_state(state);

        // why_attention returns high-spin atom with Cause.
        let (status, body) =
            post_execute(&app, "why_attention", serde_json::json!({"min_spin": 0.5})).await;
        assert_eq!(status, StatusCode::OK);
        let att: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(att["min_spin"], 0.5);
        let items = att["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["which"]["id"], "nucleus:alert-1");
        assert_eq!(items[0]["why"]["spin"], 0.92);
        assert_eq!(
            items[0]["why"]["cause"]["reason"],
            "payment anomaly detected"
        );
        assert_eq!(items[0]["why"]["cause"]["source"], "sql");

        // why_entity returns full walk card including How edges.
        let (status, body) = post_execute(
            &app,
            "why_entity",
            serde_json::json!({"id": "nucleus:alert-1"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let card: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(card["which"]["id"], "nucleus:alert-1");
        assert_eq!(card["what"]["label"], "Payment Anomaly");
        let how = card["how"].as_array().unwrap();
        assert_eq!(how.len(), 1);
        assert_eq!(how[0]["to_id"], "nucleus:alert-2");
        assert_eq!(how[0]["relation"], "electron");

        // why_entity returns 404 when entity does not exist.
        let (status, _) = post_execute(
            &app,
            "why_entity",
            serde_json::json!({"id": "nucleus:missing"}),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // why_which returns hash-384 similarity hits.
        let (status, body) = post_execute(
            &app,
            "why_which",
            serde_json::json!({"text": "payment anomaly fraud spike on card payments", "k": 2}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let which: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(which["query"], "payment anomaly fraud spike on card payments");
        assert_eq!(which["k"], 2);
        let hits = which["hits"].as_array().unwrap();
        assert!(!hits.is_empty());
        assert_eq!(hits[0]["id"], "nucleus:alert-1");
        assert_eq!(hits[0]["model"], "hash-384");

        // why_ontology returns inferred ontology and live graph stats.
        let (status, body) = post_execute(&app, "why_ontology", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK);
        let ont: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let entity_types = ont["ontology"]["entity_types"].as_array().unwrap();
        assert!(entity_types.iter().any(|t| t["name"] == "atom"));
        let relations = ont["ontology"]["relations"].as_array().unwrap();
        assert!(relations.iter().any(|r| r["name"] == "electron"));
        assert!(ont["stats"].is_object());
    }
}
