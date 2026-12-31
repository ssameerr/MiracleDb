//! File Import & Schema Inference API
//!
//! Provides multipart file upload endpoints to import CSV, JSON, NDJSON/JSONL,
//! and Parquet payloads directly into DataFusion `MemTable`s backed by
//! `MiracleEngine`, and to infer Arrow schemas with sample rows.

use arrow::array::{
    BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    LargeStringArray, StringArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use axum::extract::{DefaultBodyLimit, Extension, Multipart, Path, Query};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use bytes::Bytes;
use datafusion::datasource::MemTable;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use std::io::Cursor;
use std::sync::Arc;

use crate::engine::MiracleEngine;

/// Maximum accepted uploaded file size (32 MB).
pub const MAX_UPLOAD_BYTES: usize = 32 * 1024 * 1024;

/// Extra allowance for multipart boundaries and part headers so a 32 MB file
/// reaches our handler-level size check cleanly.
const MULTIPART_OVERHEAD_BYTES: usize = 1024 * 1024;

/// Maximum number of preview rows returned by `/import/infer-schema`.
const DEFAULT_SAMPLE_ROWS: usize = 10;

/// Build the file import and schema inference router.
///
/// Mounted by `api/mod.rs` under `/api/v1`.
pub fn routes() -> Router {
    Router::new()
        .route("/tables/:name/import-file", post(import_file_handler))
        .route("/import/infer-schema", post(infer_schema_handler))
        .layer(DefaultBodyLimit::max(
            MAX_UPLOAD_BYTES + MULTIPART_OVERHEAD_BYTES,
        ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ImportFormat {
    Csv,
    Json,
    Ndjson,
    Parquet,
}

impl ImportFormat {
    fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "csv" => Ok(Self::Csv),
            "json" => Ok(Self::Json),
            "ndjson" | "jsonl" => Ok(Self::Ndjson),
            "parquet" => Ok(Self::Parquet),
            other => Err(format!(
                "Unsupported import format '{}'; expected csv, json, ndjson, jsonl, or parquet",
                other
            )),
        }
    }

    fn from_filename(filename: Option<&str>) -> Option<Self> {
        let name = filename?;
        let ext = std::path::Path::new(name)
            .extension()
            .and_then(|e| e.to_str())?
            .to_ascii_lowercase();
        match ext.as_str() {
            "csv" => Some(Self::Csv),
            "json" => Some(Self::Json),
            "ndjson" | "jsonl" => Some(Self::Ndjson),
            "parquet" => Some(Self::Parquet),
            _ => None,
        }
    }

    fn resolve(explicit: Option<&str>, filename: Option<&str>) -> Result<Self, String> {
        if let Some(raw) = explicit {
            if !raw.trim().is_empty() {
                return Self::parse(raw);
            }
        }
        Ok(Self::from_filename(filename).unwrap_or(Self::Json))
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Json => "json",
            Self::Ndjson => "ndjson",
            Self::Parquet => "parquet",
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ImportQuery {
    #[serde(default)]
    pub format: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ColumnSchema {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ImportFileResponse {
    pub table: String,
    pub format: String,
    pub rows_imported: usize,
    pub columns: Vec<ColumnSchema>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct InferSchemaResponse {
    pub format: String,
    pub columns: Vec<ColumnSchema>,
    pub sample_rows: Vec<serde_json::Value>,
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(serde_json::json!({ "error": message.into() }))).into_response()
}

fn is_valid_table_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

async fn read_field_with_limit(
    field: &mut axum::extract::multipart::Field<'_>,
    max_bytes: usize,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let mut buf = Vec::new();
    while let Some(chunk) = field.chunk().await.map_err(|e| {
        let status = if e.status() == StatusCode::PAYLOAD_TOO_LARGE {
            StatusCode::PAYLOAD_TOO_LARGE
        } else {
            StatusCode::BAD_REQUEST
        };
        (status, format!("Failed to read multipart field: {}", e))
    })? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                format!(
                    "Uploaded file exceeds maximum allowed size of {} bytes",
                    max_bytes
                ),
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

async fn extract_uploaded_file(
    mut multipart: Multipart,
) -> Result<(Option<String>, Vec<u8>), (StatusCode, String)> {
    let mut first_field: Option<(Option<String>, Vec<u8>)> = None;

    while let Some(mut field) = multipart.next_field().await.map_err(|e| {
        let status = if e.status() == StatusCode::PAYLOAD_TOO_LARGE {
            StatusCode::PAYLOAD_TOO_LARGE
        } else {
            StatusCode::BAD_REQUEST
        };
        (status, format!("Invalid multipart request: {}", e))
    })? {
        let field_name = field.name().map(|s| s.to_owned());
        let file_name = field.file_name().map(|s| s.to_owned());

        if field_name.as_deref() == Some("file") {
            let bytes = read_field_with_limit(&mut field, MAX_UPLOAD_BYTES).await?;
            return Ok((file_name, bytes));
        }

        if first_field.is_none() {
            let bytes = read_field_with_limit(&mut field, MAX_UPLOAD_BYTES).await?;
            first_field = Some((file_name, bytes));
        }
    }

    first_field.ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            "No file field found in multipart upload".to_string(),
        )
    })
}

fn decode_csv(data: &[u8]) -> Result<(SchemaRef, Vec<RecordBatch>), (StatusCode, String)> {
    if data.iter().all(|b| b.is_ascii_whitespace()) {
        return Err((StatusCode::BAD_REQUEST, "CSV payload is empty".to_string()));
    }

    let (schema, _) = arrow::csv::reader::Format::default()
        .with_header(true)
        .infer_schema(Cursor::new(data), None)
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("Failed to infer CSV schema: {}", e),
            )
        })?;
    let schema = Arc::new(schema);

    let reader = arrow::csv::ReaderBuilder::new(schema.clone())
        .with_header(true)
        .build(Cursor::new(data))
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("Failed to build CSV reader: {}", e),
            )
        })?;

    let mut batches = Vec::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("Failed to read CSV batch: {}", e),
            )
        })?;
        batches.push(batch);
    }

    Ok((schema, batches))
}

fn decode_ndjson(data: &[u8]) -> Result<(SchemaRef, Vec<RecordBatch>), (StatusCode, String)> {
    if data.iter().all(|b| b.is_ascii_whitespace()) {
        return Err((
            StatusCode::BAD_REQUEST,
            "NDJSON payload is empty".to_string(),
        ));
    }

    let (schema, _) = arrow::json::reader::infer_json_schema(Cursor::new(data), None).map_err(
        |e| {
            (
                StatusCode::BAD_REQUEST,
                format!("Failed to infer JSON schema: {}", e),
            )
        },
    )?;
    let schema = Arc::new(schema);

    let reader = arrow::json::ReaderBuilder::new(schema.clone())
        .build(Cursor::new(data))
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("Failed to build JSON reader: {}", e),
            )
        })?;

    let mut batches = Vec::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("Failed to read JSON batch: {}", e),
            )
        })?;
        batches.push(batch);
    }

    Ok((schema, batches))
}

fn decode_json(data: &[u8]) -> Result<(SchemaRef, Vec<RecordBatch>), (StatusCode, String)> {
    if data.iter().all(|b| b.is_ascii_whitespace()) {
        return Err((
            StatusCode::BAD_REQUEST,
            "JSON payload is empty".to_string(),
        ));
    }

    let value: serde_json::Value = serde_json::from_slice(data).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("Failed to parse JSON payload: {}", e),
        )
    })?;

    let mut ndjson = Vec::with_capacity(data.len());
    match value {
        serde_json::Value::Array(items) => {
            if items.is_empty() {
                return Ok((Arc::new(Schema::empty()), Vec::new()));
            }
            for (idx, item) in items.iter().enumerate() {
                if !item.is_object() {
                    return Err((
                        StatusCode::BAD_REQUEST,
                        format!("JSON array element at index {} must be an object", idx),
                    ));
                }
                serde_json::to_writer(&mut ndjson, item).map_err(|e| {
                    (
                        StatusCode::BAD_REQUEST,
                        format!("Failed to normalize JSON object: {}", e),
                    )
                })?;
                ndjson.push(b'\n');
            }
        }
        obj @ serde_json::Value::Object(_) => {
            serde_json::to_writer(&mut ndjson, &obj).map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    format!("Failed to normalize JSON object: {}", e),
                )
            })?;
            ndjson.push(b'\n');
        }
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "JSON payload must be an object or an array of objects".to_string(),
            ));
        }
    }

    decode_ndjson(&ndjson)
}

fn decode_parquet(data: Vec<u8>) -> Result<(SchemaRef, Vec<RecordBatch>), (StatusCode, String)> {
    if data.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "Parquet payload is empty".to_string(),
        ));
    }

    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data)).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("Failed to open Parquet payload: {}", e),
        )
    })?;
    let schema = builder.schema().clone();
    let reader = builder.build().map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("Failed to build Parquet reader: {}", e),
        )
    })?;

    let mut batches = Vec::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("Failed to read Parquet batch: {}", e),
            )
        })?;
        batches.push(batch);
    }

    Ok((schema, batches))
}

fn decode_bytes(
    data: Vec<u8>,
    format: ImportFormat,
) -> Result<(SchemaRef, Vec<RecordBatch>), (StatusCode, String)> {
    match format {
        ImportFormat::Csv => decode_csv(&data),
        ImportFormat::Json => decode_json(&data),
        ImportFormat::Ndjson => decode_ndjson(&data),
        ImportFormat::Parquet => decode_parquet(data),
    }
}

fn schema_to_columns(schema: &Schema) -> Vec<ColumnSchema> {
    schema
        .fields()
        .iter()
        .map(|f| ColumnSchema {
            name: f.name().clone(),
            data_type: f.data_type().to_string(),
            nullable: f.is_nullable(),
        })
        .collect()
}

fn batches_to_sample_rows(batches: &[RecordBatch], max_rows: usize) -> Vec<serde_json::Value> {
    let mut rows = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        for row_idx in 0..batch.num_rows() {
            if rows.len() >= max_rows {
                return rows;
            }
            let mut row = serde_json::Map::with_capacity(batch.num_columns());
            for col_idx in 0..batch.num_columns() {
                let col_name = schema.field(col_idx).name().clone();
                let col = batch.column(col_idx).as_ref();
                let value = if col.is_null(row_idx) {
                    serde_json::Value::Null
                } else {
                    match col.data_type() {
                        DataType::Null => serde_json::Value::Null,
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
                        _ => array_value_to_string(col, row_idx)
                            .map(serde_json::Value::String)
                            .unwrap_or(serde_json::Value::Null),
                    }
                };
                row.insert(col_name, value);
            }
            rows.push(serde_json::Value::Object(row));
        }
    }
    rows
}

/// `POST /tables/:name/import-file`
async fn import_file_handler(
    Path(name): Path<String>,
    Query(query): Query<ImportQuery>,
    Extension(engine): Extension<Arc<MiracleEngine>>,
    multipart: Multipart,
) -> Response {
    if !is_valid_table_name(&name) {
        return error_response(
            StatusCode::BAD_REQUEST,
            format!("Invalid table name '{}'", name),
        );
    }

    let (filename, data) = match extract_uploaded_file(multipart).await {
        Ok(res) => res,
        Err((status, msg)) => return error_response(status, msg),
    };

    let format = match ImportFormat::resolve(query.format.as_deref(), filename.as_deref()) {
        Ok(fmt) => fmt,
        Err(msg) => return error_response(StatusCode::BAD_REQUEST, msg),
    };

    let (schema, batches) = match decode_bytes(data, format) {
        Ok(res) => res,
        Err((status, msg)) => return error_response(status, msg),
    };

    let rows_imported: usize = batches.iter().map(|b| b.num_rows()).sum();
    let columns = schema_to_columns(schema.as_ref());

    let partitions = if batches.is_empty() {
        vec![]
    } else {
        vec![batches]
    };

    let mem_table = match MemTable::try_new(schema, partitions) {
        Ok(t) => t,
        Err(e) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to construct in-memory table: {}", e),
            );
        }
    };

    // Replace existing table if already registered.
    let _ = engine.ctx.deregister_table(name.as_str());
    if let Err(e) = engine.ctx.register_table(name.as_str(), Arc::new(mem_table)) {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to register table '{}': {}", name, e),
        );
    }

    (
        StatusCode::OK,
        Json(ImportFileResponse {
            table: name,
            format: format.as_str().to_string(),
            rows_imported,
            columns,
        }),
    )
        .into_response()
}

/// `POST /import/infer-schema`
async fn infer_schema_handler(Query(query): Query<ImportQuery>, multipart: Multipart) -> Response {
    let (filename, data) = match extract_uploaded_file(multipart).await {
        Ok(res) => res,
        Err((status, msg)) => return error_response(status, msg),
    };

    let format = match ImportFormat::resolve(query.format.as_deref(), filename.as_deref()) {
        Ok(fmt) => fmt,
        Err(msg) => return error_response(StatusCode::BAD_REQUEST, msg),
    };

    let (schema, batches) = match decode_bytes(data, format) {
        Ok(res) => res,
        Err((status, msg)) => return error_response(status, msg),
    };

    let columns = schema_to_columns(schema.as_ref());
    let sample_rows = batches_to_sample_rows(&batches, DEFAULT_SAMPLE_ROWS);

    (
        StatusCode::OK,
        Json(InferSchemaResponse {
            format: format.as_str().to_string(),
            columns,
            sample_rows,
        }),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{header, Request};
    use tower::ServiceExt;

    fn build_multipart_body(
        boundary: &str,
        field_name: &str,
        filename: &str,
        content_type: &str,
        bytes: &[u8],
    ) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(format!("--{}\r\n", boundary).as_bytes());
        body.extend_from_slice(
            format!(
                "Content-Disposition: form-data; name=\"{}\"; filename=\"{}\"\r\n",
                field_name, filename
            )
            .as_bytes(),
        );
        body.extend_from_slice(format!("Content-Type: {}\r\n\r\n", content_type).as_bytes());
        body.extend_from_slice(bytes);
        body.extend_from_slice(format!("\r\n--{}--\r\n", boundary).as_bytes());
        body
    }

    fn make_parquet_bytes() -> Vec<u8> {
        use arrow::array::{Float64Array, Int64Array, StringArray};
        use arrow::datatypes::Field;
        use parquet::arrow::ArrowWriter;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("score", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])),
                Arc::new(Float64Array::from(vec![Some(1.5), None, Some(3.25)])),
            ],
        )
        .unwrap();

        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buf
    }

    fn test_app(engine: Arc<MiracleEngine>) -> Router {
        routes().layer(Extension(engine))
    }

    async fn read_json_response(resp: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn query_row_count(engine: &MiracleEngine, table: &str) -> usize {
        let df = engine
            .query(&format!("SELECT * FROM \"{}\"", table))
            .await
            .unwrap();
        let batches = df.collect().await.unwrap();
        batches.iter().map(|b| b.num_rows()).sum()
    }

    #[tokio::test]
    async fn test_import_csv_and_replace_existing_table() {
        let dir = tempfile::tempdir().unwrap();
        let csv_path = dir.path().join("users.csv");
        std::fs::write(&csv_path, "id,name,active\n1,Alice,true\n2,Bob,false\n").unwrap();
        let csv_bytes = std::fs::read(&csv_path).unwrap();

        let engine = Arc::new(MiracleEngine::new().await.unwrap());
        let boundary = "miracle-boundary-csv";
        let body = build_multipart_body(boundary, "file", "users.csv", "text/csv", &csv_bytes);

        let resp = test_app(engine.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/tables/import_csv_users/import-file")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let json: ImportFileResponse = serde_json::from_value(read_json_response(resp).await).unwrap();
        assert_eq!(json.table, "import_csv_users");
        assert_eq!(json.format, "csv");
        assert_eq!(json.rows_imported, 2);
        assert_eq!(json.columns.len(), 3);
        assert_eq!(json.columns[0].name, "id");
        assert_eq!(json.columns[1].name, "name");
        assert_eq!(json.columns[2].name, "active");
        assert_eq!(query_row_count(&engine, "import_csv_users").await, 2);

        // Replace table with a single-row CSV
        let csv_v2 = b"id,name,active\n99,Carol,true\n";
        let body_v2 =
            build_multipart_body(boundary, "file", "users_v2.csv", "text/csv", csv_v2);
        let resp_v2 = test_app(engine.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/tables/import_csv_users/import-file?format=csv")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body_v2))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp_v2.status(), StatusCode::OK);
        let json_v2: ImportFileResponse =
            serde_json::from_value(read_json_response(resp_v2).await).unwrap();
        assert_eq!(json_v2.rows_imported, 1);
        assert_eq!(query_row_count(&engine, "import_csv_users").await, 1);
    }

    #[tokio::test]
    async fn test_import_json_array_and_single_object() {
        let dir = tempfile::tempdir().unwrap();
        let json_path = dir.path().join("items.json");
        std::fs::write(
            &json_path,
            r#"[{"id":1,"name":"Widget","price":9.5},{"id":2,"name":"Gadget","price":12.0}]"#,
        )
        .unwrap();
        let json_bytes = std::fs::read(&json_path).unwrap();

        let engine = Arc::new(MiracleEngine::new().await.unwrap());
        let boundary = "miracle-boundary-json";
        let body = build_multipart_body(
            boundary,
            "file",
            "items.json",
            "application/json",
            &json_bytes,
        );

        let resp = test_app(engine.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/tables/import_json_items/import-file")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let parsed: ImportFileResponse =
            serde_json::from_value(read_json_response(resp).await).unwrap();
        assert_eq!(parsed.format, "json");
        assert_eq!(parsed.rows_imported, 2);
        assert_eq!(parsed.columns.len(), 3);
        assert_eq!(query_row_count(&engine, "import_json_items").await, 2);

        // Single JSON object with explicit query format
        let single = br#"{"id":7,"name":"Solo"}"#;
        let single_body = build_multipart_body(
            boundary,
            "upload",
            "payload.dat",
            "application/octet-stream",
            single,
        );
        let resp_single = test_app(engine.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/tables/import_json_single/import-file")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(single_body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp_single.status(), StatusCode::OK);
        let parsed_single: ImportFileResponse =
            serde_json::from_value(read_json_response(resp_single).await).unwrap();
        assert_eq!(parsed_single.format, "json");
        assert_eq!(parsed_single.rows_imported, 1);
        assert_eq!(query_row_count(&engine, "import_json_single").await, 1);
    }

    #[tokio::test]
    async fn test_import_ndjson_from_jsonl_extension() {
        let dir = tempfile::tempdir().unwrap();
        let ndjson_path = dir.path().join("events.jsonl");
        std::fs::write(
            &ndjson_path,
            "{\"id\":1,\"event\":\"open\"}\n{\"id\":2,\"event\":\"click\"}\n{\"id\":3,\"event\":\"close\"}\n",
        )
        .unwrap();
        let bytes = std::fs::read(&ndjson_path).unwrap();

        let engine = Arc::new(MiracleEngine::new().await.unwrap());
        let boundary = "miracle-boundary-ndjson";
        let body = build_multipart_body(
            boundary,
            "file",
            "events.jsonl",
            "application/x-ndjson",
            &bytes,
        );

        let resp = test_app(engine.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/tables/import_ndjson_events/import-file")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let parsed: ImportFileResponse =
            serde_json::from_value(read_json_response(resp).await).unwrap();
        assert_eq!(parsed.format, "ndjson");
        assert_eq!(parsed.rows_imported, 3);
        assert_eq!(parsed.columns.len(), 2);
        assert_eq!(query_row_count(&engine, "import_ndjson_events").await, 3);
    }

    #[tokio::test]
    async fn test_import_parquet() {
        let dir = tempfile::tempdir().unwrap();
        let pq_path = dir.path().join("metrics.parquet");
        let pq_bytes = make_parquet_bytes();
        std::fs::write(&pq_path, &pq_bytes).unwrap();
        let read_back = std::fs::read(&pq_path).unwrap();

        let engine = Arc::new(MiracleEngine::new().await.unwrap());
        let boundary = "miracle-boundary-parquet";
        let body = build_multipart_body(
            boundary,
            "file",
            "metrics.parquet",
            "application/vnd.apache.parquet",
            &read_back,
        );

        let resp = test_app(engine.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/tables/import_parquet_metrics/import-file")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let parsed: ImportFileResponse =
            serde_json::from_value(read_json_response(resp).await).unwrap();
        assert_eq!(parsed.format, "parquet");
        assert_eq!(parsed.rows_imported, 3);
        assert_eq!(parsed.columns.len(), 3);
        assert_eq!(parsed.columns[0].name, "id");
        assert_eq!(parsed.columns[0].data_type, "Int64");
        assert!(!parsed.columns[0].nullable);
        assert_eq!(parsed.columns[2].name, "score");
        assert!(parsed.columns[2].nullable);
        assert_eq!(query_row_count(&engine, "import_parquet_metrics").await, 3);
    }

    #[tokio::test]
    async fn test_infer_schema_all_formats() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(MiracleEngine::new().await.unwrap());

        let csv_path = dir.path().join("sample.csv");
        std::fs::write(&csv_path, "id,city\n1,Paris\n2,Tokyo\n").unwrap();

        let json_path = dir.path().join("sample.json");
        std::fs::write(&json_path, r#"[{"id":1,"city":"Paris"},{"id":2,"city":"Tokyo"}]"#)
            .unwrap();

        let ndjson_path = dir.path().join("sample.ndjson");
        std::fs::write(
            &ndjson_path,
            "{\"id\":1,\"city\":\"Paris\"}\n{\"id\":2,\"city\":\"Tokyo\"}\n",
        )
        .unwrap();

        let pq_path = dir.path().join("sample.parquet");
        std::fs::write(&pq_path, make_parquet_bytes()).unwrap();

        let cases = [
            ("csv", "sample.csv", "text/csv", std::fs::read(&csv_path).unwrap(), 2usize),
            (
                "json",
                "sample.json",
                "application/json",
                std::fs::read(&json_path).unwrap(),
                2usize,
            ),
            (
                "ndjson",
                "sample.ndjson",
                "application/x-ndjson",
                std::fs::read(&ndjson_path).unwrap(),
                2usize,
            ),
            (
                "parquet",
                "sample.parquet",
                "application/vnd.apache.parquet",
                std::fs::read(&pq_path).unwrap(),
                3usize,
            ),
        ];

        for (fmt, filename, content_type, data, expected_rows) in cases {
            let boundary = format!("miracle-infer-{}", fmt);
            let body = build_multipart_body(&boundary, "file", filename, content_type, &data);
            let resp = test_app(engine.clone())
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!("/import/infer-schema?format={}", fmt))
                        .header(
                            header::CONTENT_TYPE,
                            format!("multipart/form-data; boundary={}", boundary),
                        )
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();

            assert_eq!(resp.status(), StatusCode::OK, "format {} failed", fmt);
            let parsed: InferSchemaResponse =
                serde_json::from_value(read_json_response(resp).await).unwrap();
            assert_eq!(parsed.format, fmt);
            assert!(!parsed.columns.is_empty());
            assert_eq!(parsed.sample_rows.len(), expected_rows);
            for col in &parsed.columns {
                assert!(!col.name.is_empty());
                assert!(!col.data_type.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn test_invalid_format_and_table_name_rejected() {
        let engine = Arc::new(MiracleEngine::new().await.unwrap());
        let boundary = "miracle-err";
        let body = build_multipart_body(boundary, "file", "data.xml", "application/xml", b"<a/>");

        let resp_fmt = test_app(engine.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/import/infer-schema?format=xml")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_fmt.status(), StatusCode::BAD_REQUEST);

        let resp_tbl = test_app(engine)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/tables/bad%20name/import-file?format=csv")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={}", boundary),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_tbl.status(), StatusCode::BAD_REQUEST);
    }
}
