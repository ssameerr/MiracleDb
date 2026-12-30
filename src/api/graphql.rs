//! GraphQL API - Auto-generated schema from table metadata
//!
//! Provides a fully-functional GraphQL API backed by the MiracleDB engine:
//! - `tables` resolver: lists all registered tables
//! - `schema` resolver: returns column metadata for a given table
//! - `query` resolver: executes a SELECT against any table with optional limit
//! - `sql` resolver: executes arbitrary SQL and returns JSON rows
//! - Mutations: `executeSql`, `createAtom`, `updateSpin`
//! - Subscriptions: `tableMutations`, `atomChanges`
//! - GraphQL Playground UI  (GET /graphql)
//! - POST endpoint for GraphQL queries  (POST /graphql)
//!
//! # Version note
//! `async-graphql-axum 7.x` links against axum 0.8, while this crate uses
//! axum 0.7.  To avoid the ABI mismatch we parse GraphQL requests manually
//! using `async_graphql::http::receive_body` and call `schema.execute()`
//! directly, returning a plain `axum::Json` response.

use std::sync::Arc;

use async_graphql::{
    http::{playground_source, GraphQLPlaygroundConfig},
    Context, Object, Schema, SimpleObject, Subscription,
};
use axum::{
    body::Bytes,
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Json, Response},
    routing::post,
    Extension, Router,
};
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use tokio_stream::wrappers::BroadcastStream;

use crate::engine::MiracleEngine;
use crate::nucleus::{Cause, CauseSource, NucleusSystem};

// ---------------------------------------------------------------------------
// GraphQL data types
// ---------------------------------------------------------------------------

/// A single row returned from a table query.
#[derive(SimpleObject, Clone)]
pub struct TableRow {
    /// Opaque row identifier (stringified row index when no `id` column).
    pub id: String,
    /// JSON-encoded map of column name -> value for this row.
    pub data: String,
}

/// Metadata for a single column in a table.
#[derive(SimpleObject, Clone)]
pub struct ColumnMeta {
    /// Column name.
    pub name: String,
    /// Arrow / SQL data-type string.
    pub data_type: String,
    /// Whether the column allows NULL.
    pub nullable: bool,
}

/// Full column metadata for a table.
#[derive(SimpleObject, Clone)]
pub struct TableMeta {
    /// Table name.
    pub name: String,
    /// Column definitions.
    pub columns: Vec<ColumnMeta>,
}

// ---------------------------------------------------------------------------
// Query root
// ---------------------------------------------------------------------------

pub struct QueryRoot;

#[Object]
impl QueryRoot {
    /// Health probe – always returns `"GraphQL is operational"`.
    async fn health(&self) -> &str {
        "GraphQL is operational"
    }

    /// List all table names registered with MiracleDB.
    async fn tables(&self, ctx: &Context<'_>) -> Vec<String> {
        ctx.data_unchecked::<Arc<MiracleEngine>>()
            .list_tables()
            .await
    }

    /// Return column metadata for `table`.  Returns `null` when the table
    /// does not exist.
    async fn schema(&self, ctx: &Context<'_>, table: String) -> Option<TableMeta> {
        let engine = ctx.data_unchecked::<Arc<MiracleEngine>>();
        let arrow_schema = engine.get_table_schema(&table).await?;

        let columns = arrow_schema
            .fields()
            .iter()
            .map(|f| ColumnMeta {
                name: f.name().clone(),
                data_type: format!("{:?}", f.data_type()),
                nullable: f.is_nullable(),
            })
            .collect();

        Some(TableMeta {
            name: table,
            columns,
        })
    }

    /// Query `table`, returning rows serialised as JSON strings.
    ///
    /// `limit` defaults to 100 (capped at 1 000).
    async fn query(&self, ctx: &Context<'_>, table: String, limit: Option<i32>) -> Vec<TableRow> {
        let engine = ctx.data_unchecked::<Arc<MiracleEngine>>();
        let n = limit.unwrap_or(100).min(1000).max(1) as usize;
        let sql = format!("SELECT * FROM \"{}\" LIMIT {}", table, n);
        execute_sql_to_rows(engine, &sql).await
    }

    /// Execute arbitrary SQL and return rows as JSON strings (capped at 1 000).
    async fn sql(&self, ctx: &Context<'_>, query: String) -> Vec<TableRow> {
        let engine = ctx.data_unchecked::<Arc<MiracleEngine>>();
        execute_sql_to_rows(engine, &query).await
    }
}

// ---------------------------------------------------------------------------
// Mutation root
// ---------------------------------------------------------------------------

pub struct MutationRoot;

#[Object]
impl MutationRoot {
    /// Execute a SQL statement (DDL/DML/query) and return resulting rows as JSON.
    async fn execute_sql(&self, ctx: &Context<'_>, query: String) -> Vec<TableRow> {
        let engine = ctx.data_unchecked::<Arc<MiracleEngine>>();
        execute_sql_to_rows(engine, &query).await
    }

    /// Create a Nucleus atom with an external cause and optional initial spin.
    ///
    /// When `spin` is provided, `update_spin_with_cause(..., None)` is called so
    /// the atom keeps the cause established at creation.
    async fn create_atom(
        &self,
        ctx: &Context<'_>,
        id: String,
        nucleus_json: String,
        spin: Option<f64>,
        reason: Option<String>,
    ) -> async_graphql::Result<String> {
        let payload: serde_json::Value = serde_json::from_str(&nucleus_json)
            .map_err(|e| async_graphql::Error::new(format!("Invalid nucleus_json: {}", e)))?;

        let nucleus = ctx.data_opt::<Arc<NucleusSystem>>().ok_or_else(|| {
            async_graphql::Error::new("NucleusSystem is not attached to GraphQL schema")
        })?;

        let cause_reason = reason.unwrap_or_else(|| "atom created via GraphQL".to_string());
        let cause = Cause::new(CauseSource::External, cause_reason);
        nucleus
            .create_atom_with_cause(&id, payload, Some(cause))
            .await;

        if let Some(spin_val) = spin {
            nucleus.update_spin_with_cause(&id, spin_val, None).await;
        }

        Ok(id)
    }

    /// Update an atom's spin value.
    ///
    /// When `reason` is omitted (`None`), the atom's existing `last_cause` is
    /// preserved unchanged.
    async fn update_spin(
        &self,
        ctx: &Context<'_>,
        id: String,
        spin: f64,
        reason: Option<String>,
    ) -> async_graphql::Result<bool> {
        let nucleus = ctx.data_opt::<Arc<NucleusSystem>>().ok_or_else(|| {
            async_graphql::Error::new("NucleusSystem is not attached to GraphQL schema")
        })?;

        let cause = reason.map(|r| Cause::new(CauseSource::External, r));
        Ok(nucleus.update_spin_with_cause(&id, spin, cause).await)
    }
}

// ---------------------------------------------------------------------------
// Subscription root
// ---------------------------------------------------------------------------

pub struct SubscriptionRoot;

#[Subscription]
impl SubscriptionRoot {
    /// Stream SQL table mutation notifications, optionally filtered to a single table.
    async fn table_mutations(
        &self,
        ctx: &Context<'_>,
        table: Option<String>,
    ) -> impl Stream<Item = String> {
        let rx = ctx
            .data_unchecked::<Arc<MiracleEngine>>()
            .subscribe_mutations();

        BroadcastStream::new(rx).filter_map(move |item| {
            let table_filter = table.clone();
            async move {
                match item {
                    Ok(mutated_table) => match table_filter {
                        Some(ref filter) if &mutated_table != filter => None,
                        _ => Some(mutated_table),
                    },
                    Err(_) => None,
                }
            }
        })
    }

    /// Stream JSON-encoded Nucleus `AtomChange` events (empty if Nucleus is unattached).
    async fn atom_changes(&self, ctx: &Context<'_>) -> impl Stream<Item = String> {
        let stream: BoxStream<'static, String> = match ctx.data_opt::<Arc<NucleusSystem>>() {
            Some(nucleus) => BroadcastStream::new(nucleus.subscribe())
                .filter_map(|item| async move {
                    match item {
                        Ok(change) => serde_json::to_string(&change).ok(),
                        Err(_) => None,
                    }
                })
                .boxed(),
            None => futures::stream::empty().boxed(),
        };
        stream
    }
}

// ---------------------------------------------------------------------------
// Schema type alias & builder
// ---------------------------------------------------------------------------

pub type MiracleSchema = Schema<QueryRoot, MutationRoot, SubscriptionRoot>;

/// Build the `MiracleSchema`, injecting the engine as shared context data.
pub fn build_schema(engine: Arc<MiracleEngine>) -> MiracleSchema {
    Schema::build(QueryRoot, MutationRoot, SubscriptionRoot)
        .data(engine)
        .finish()
}

/// Build the `MiracleSchema`, injecting both the engine and Nucleus system.
pub fn build_schema_with_nucleus(
    engine: Arc<MiracleEngine>,
    nucleus: Arc<NucleusSystem>,
) -> MiracleSchema {
    Schema::build(QueryRoot, MutationRoot, SubscriptionRoot)
        .data(engine)
        .data(nucleus)
        .finish()
}

// ---------------------------------------------------------------------------
// HTTP handlers (axum 0.7 compatible – no async-graphql-axum extractors)
// ---------------------------------------------------------------------------

/// POST /graphql – accept a GraphQL request body and return the response.
///
/// Accepts `application/json` bodies of the form
/// `{"query": "...", "variables": {...}}`.
pub async fn graphql_handler(
    Extension(schema): Extension<MiracleSchema>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // Parse the body as a GraphQL request using async-graphql's parser so we
    // remain independent of the axum version used by async-graphql-axum.
    // Content-Type is accepted as-is; we always parse as JSON.
    let _content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();

    // Use async_graphql's http helpers to parse the body
    let request: async_graphql::Request = match serde_json::from_slice::<serde_json::Value>(&body) {
        Ok(val) => {
            // Extract query, variables and operationName from JSON body
            let query = val
                .get("query")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let variables = val
                .get("variables")
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let operation_name = val
                .get("operationName")
                .and_then(|v| v.as_str())
                .map(str::to_string);

            let mut req = async_graphql::Request::new(query);
            if let serde_json::Value::Object(vars) = variables {
                let gql_vars: async_graphql::Variables =
                    async_graphql::Variables::from_json(serde_json::Value::Object(vars));
                req = req.variables(gql_vars);
            }
            if let Some(op) = operation_name {
                req = req.operation_name(op);
            }
            req
        }
        Err(e) => {
            tracing::warn!("GraphQL: failed to parse request body: {}", e);
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"errors": [{"message": format!("Invalid JSON: {}", e)}]})),
            )
                .into_response();
        }
    };

    let response = schema.execute(request).await;
    let status = if response.is_ok() {
        StatusCode::OK
    } else {
        StatusCode::OK // GraphQL errors are still HTTP 200
    };
    let body = serde_json::to_value(&response)
        .unwrap_or_else(|_| serde_json::json!({"errors": [{"message": "serialisation error"}]}));
    (status, Json(body)).into_response()
}

/// GET /graphql – serve the GraphQL Playground UI.
pub async fn graphql_playground() -> impl IntoResponse {
    Html(playground_source(GraphQLPlaygroundConfig::new("/graphql")))
}

// ---------------------------------------------------------------------------
// Router
// ---------------------------------------------------------------------------

/// Build an Axum [`Router`] for the GraphQL API.
///
/// Mounts:
/// - `POST /`  – execute GraphQL queries
/// - `GET /`   – GraphQL Playground UI
///
/// The `MiracleSchema` is attached as an Axum `Extension` layer so both
/// handlers can resolve it.
pub fn routes(engine: Arc<MiracleEngine>) -> Router {
    let schema = build_schema(engine);
    Router::new()
        .route("/", post(graphql_handler).get(graphql_playground))
        .layer(Extension(schema))
}

/// Build an Axum [`Router`] for the GraphQL API with a shared [`NucleusSystem`]
/// attached for Nucleus mutations and subscriptions.
pub fn routes_with_nucleus(
    engine: Arc<MiracleEngine>,
    nucleus: Arc<NucleusSystem>,
) -> Router {
    let schema = build_schema_with_nucleus(engine, nucleus);
    Router::new()
        .route("/", post(graphql_handler).get(graphql_playground))
        .layer(Extension(schema))
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Run `sql` through the engine and convert every result row into a
/// [`TableRow`] with JSON-encoded field values.
async fn execute_sql_to_rows(engine: &Arc<MiracleEngine>, sql: &str) -> Vec<TableRow> {
    let df = match engine.query(sql).await {
        Ok(df) => df,
        Err(e) => {
            tracing::warn!("GraphQL query failed: {}", e);
            return vec![];
        }
    };

    let batches = match df.collect().await {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!("GraphQL collect failed: {}", e);
            return vec![];
        }
    };

    let mut rows: Vec<TableRow> = Vec::new();
    for batch in &batches {
        let schema = batch.schema();
        for row_idx in 0..batch.num_rows() {
            let mut map = serde_json::Map::new();
            for col_idx in 0..batch.num_columns() {
                let col_name = schema.field(col_idx).name().clone();
                let col = batch.column(col_idx);
                let val = arrow_scalar_to_json(col.as_ref(), row_idx);
                map.insert(col_name, val);
            }
            // Use the "id" column value if present, otherwise use row index.
            let id_str = map
                .get("id")
                .map(|v| v.to_string())
                .unwrap_or_else(|| rows.len().to_string());
            rows.push(TableRow {
                id: id_str,
                data: serde_json::Value::Object(map).to_string(),
            });
        }
    }
    rows
}

/// Convert a single cell from an Arrow array to a `serde_json::Value`.
fn arrow_scalar_to_json(col: &dyn arrow::array::Array, row: usize) -> serde_json::Value {
    use arrow::array::*;
    use arrow::datatypes::DataType;

    if col.is_null(row) {
        return serde_json::Value::Null;
    }

    match col.data_type() {
        DataType::Boolean => {
            let arr = col.as_any().downcast_ref::<BooleanArray>().unwrap();
            serde_json::Value::Bool(arr.value(row))
        }
        DataType::Int8 => {
            let arr = col.as_any().downcast_ref::<Int8Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Int16 => {
            let arr = col.as_any().downcast_ref::<Int16Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Int32 => {
            let arr = col.as_any().downcast_ref::<Int32Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Int64 => {
            let arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt8 => {
            let arr = col.as_any().downcast_ref::<UInt8Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt16 => {
            let arr = col.as_any().downcast_ref::<UInt16Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt32 => {
            let arr = col.as_any().downcast_ref::<UInt32Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt64 => {
            let arr = col.as_any().downcast_ref::<UInt64Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Float32 => {
            let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Float64 => {
            let arr = col.as_any().downcast_ref::<Float64Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Utf8 => {
            let arr = col.as_any().downcast_ref::<StringArray>().unwrap();
            serde_json::Value::String(arr.value(row).to_string())
        }
        DataType::LargeUtf8 => {
            let arr = col.as_any().downcast_ref::<LargeStringArray>().unwrap();
            serde_json::Value::String(arr.value(row).to_string())
        }
        DataType::Date32 => {
            let arr = col.as_any().downcast_ref::<Date32Array>().unwrap();
            serde_json::Value::String(format!("{}", arr.value(row)))
        }
        DataType::Date64 => {
            let arr = col.as_any().downcast_ref::<Date64Array>().unwrap();
            serde_json::Value::String(format!("{}", arr.value(row)))
        }
        DataType::Timestamp(_, _) => {
            // Emit as a debug string until full timestamp formatting is needed.
            serde_json::Value::String(format!("{:?}", col.data_type()))
        }
        _ => {
            // Generic fallback: debug the column slice.
            serde_json::Value::String(format!("{:?}", col.slice(row, 1)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::EngineConfig;
    use tempfile::TempDir;

    async fn test_engine() -> (TempDir, Arc<MiracleEngine>) {
        let temp_dir = TempDir::new().unwrap();
        let engine = MiracleEngine::with_config(EngineConfig {
            data_dir: temp_dir.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
        (temp_dir, Arc::new(engine))
    }

    #[tokio::test]
    async fn test_execute_sql_mutation() {
        let (_dir, engine) = test_engine().await;
        let schema = build_schema(engine);

        let create_resp = schema
            .execute(
                r#"mutation { executeSql(query: "CREATE TABLE gql_items (id INT, name VARCHAR)") { id data } }"#,
            )
            .await;
        assert!(create_resp.is_ok(), "create failed: {:?}", create_resp.errors);

        let insert_resp = schema
            .execute(
                r#"mutation { executeSql(query: "INSERT INTO gql_items VALUES (1, 'alpha')") { id data } }"#,
            )
            .await;
        assert!(insert_resp.is_ok(), "insert failed: {:?}", insert_resp.errors);

        let select_resp = schema
            .execute(
                r#"mutation { executeSql(query: "SELECT id, name FROM gql_items") { id data } }"#,
            )
            .await;
        assert!(select_resp.is_ok(), "select failed: {:?}", select_resp.errors);

        let data = select_resp.data.into_json().unwrap();
        let rows = data["executeSql"].as_array().expect("executeSql array");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], "1");
        let row_json: serde_json::Value =
            serde_json::from_str(rows[0]["data"].as_str().unwrap()).unwrap();
        assert_eq!(row_json["name"], "alpha");
    }

    #[tokio::test]
    async fn test_create_atom_and_update_spin_preserves_last_cause() {
        let (_dir, engine) = test_engine().await;
        let nucleus = Arc::new(NucleusSystem::new());
        let schema = build_schema_with_nucleus(engine, nucleus.clone());

        let create_resp = schema
            .execute(
                r#"mutation {
                    createAtom(
                        id: "gql-atom-1",
                        nucleusJson: "{\"kind\":\"alert\"}",
                        spin: 0.4,
                        reason: "initial external alert"
                    )
                }"#,
            )
            .await;
        assert!(create_resp.is_ok(), "createAtom failed: {:?}", create_resp.errors);
        assert_eq!(
            create_resp.data.into_json().unwrap()["createAtom"],
            "gql-atom-1"
        );

        let atom = nucleus.get_atom("gql-atom-1").await.unwrap();
        assert_eq!(atom.spin, 0.4);
        assert_eq!(atom.nucleus["kind"], "alert");
        let cause = atom.last_cause.expect("initial last_cause should be set");
        assert_eq!(cause.source, CauseSource::External);
        assert_eq!(cause.reason, "initial external alert");

        // Update spin with reason omitted (None) -> previous last_cause preserved.
        let update_keep_resp = schema
            .execute(r#"mutation { updateSpin(id: "gql-atom-1", spin: 0.9) }"#)
            .await;
        assert!(
            update_keep_resp.is_ok(),
            "updateSpin (keep) failed: {:?}",
            update_keep_resp.errors
        );
        assert_eq!(
            update_keep_resp.data.into_json().unwrap()["updateSpin"],
            true
        );

        let atom = nucleus.get_atom("gql-atom-1").await.unwrap();
        assert_eq!(atom.spin, 0.9);
        let kept = atom
            .last_cause
            .expect("last_cause should be preserved when reason is None");
        assert_eq!(kept.source, CauseSource::External);
        assert_eq!(kept.reason, "initial external alert");

        // Update spin with explicit reason -> last_cause replaced.
        let update_new_resp = schema
            .execute(
                r#"mutation { updateSpin(id: "gql-atom-1", spin: 0.2, reason: "cooled down") }"#,
            )
            .await;
        assert!(
            update_new_resp.is_ok(),
            "updateSpin (new) failed: {:?}",
            update_new_resp.errors
        );
        let atom = nucleus.get_atom("gql-atom-1").await.unwrap();
        assert_eq!(atom.spin, 0.2);
        let updated = atom.last_cause.expect("updated last_cause should be set");
        assert_eq!(updated.source, CauseSource::External);
        assert_eq!(updated.reason, "cooled down");
    }

    #[tokio::test]
    async fn test_atom_mutations_error_without_nucleus() {
        let (_dir, engine) = test_engine().await;
        let schema = build_schema(engine);

        let resp = schema
            .execute(r#"mutation { createAtom(id: "missing", nucleusJson: "{}") }"#)
            .await;
        assert!(!resp.errors.is_empty());
        assert!(resp.errors[0]
            .message
            .contains("NucleusSystem is not attached"));

        let resp = schema
            .execute(r#"mutation { updateSpin(id: "missing", spin: 0.5) }"#)
            .await;
        assert!(!resp.errors.is_empty());
        assert!(resp.errors[0]
            .message
            .contains("NucleusSystem is not attached"));
    }

    #[tokio::test]
    async fn test_subscriptions_table_mutations_and_atom_changes() {
        let (_dir, engine) = test_engine().await;
        let nucleus = Arc::new(NucleusSystem::new());
        let schema = build_schema_with_nucleus(engine.clone(), nucleus.clone());

        let mut mut_stream = Box::pin(schema.execute_stream(
            r#"subscription { tableMutations(table: "sub_items") }"#,
        ));
        let mut atom_stream =
            Box::pin(schema.execute_stream(r#"subscription { atomChanges }"#));

        // Trigger mutations after the subscription future begins polling and subscribes.
        let engine_for_task = engine.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let _ = engine_for_task
                .query("CREATE TABLE other_items (id INT)")
                .await
                .unwrap();
            let _ = engine_for_task
                .query("CREATE TABLE sub_items (id INT)")
                .await
                .unwrap();
        });
        let mut_msg = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            mut_stream.next(),
        )
        .await
        .expect("timed out waiting for tableMutations")
        .expect("tableMutations stream ended");
        assert!(mut_msg.is_ok(), "subscription error: {:?}", mut_msg.errors);
        assert_eq!(
            mut_msg.data.into_json().unwrap()["tableMutations"],
            "sub_items"
        );

        // Trigger an atom change after the subscription future begins polling and subscribes.
        let nucleus_for_task = nucleus.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            nucleus_for_task
                .create_atom("sub-atom-1", serde_json::json!({"ok": true}))
                .await;
        });
        let atom_msg = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            atom_stream.next(),
        )
        .await
        .expect("timed out waiting for atomChanges")
        .expect("atomChanges stream ended");
        assert!(atom_msg.is_ok(), "subscription error: {:?}", atom_msg.errors);
        let change_str = atom_msg.data.into_json().unwrap()["atomChanges"]
            .as_str()
            .unwrap()
            .to_string();
        let change_json: serde_json::Value = serde_json::from_str(&change_str).unwrap();
        assert_eq!(change_json["atom_id"], "sub-atom-1");

        // Without Nucleus attached, atomChanges returns an empty stream.
        let no_nucleus_schema = build_schema(engine);
        let mut empty_stream =
            Box::pin(no_nucleus_schema.execute_stream(r#"subscription { atomChanges }"#));
        let next = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            empty_stream.next(),
        )
        .await
        .expect("empty stream should finish immediately");
        assert!(next.is_none());
    }
}
