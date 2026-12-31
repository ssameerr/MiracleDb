//! Export Module - Data export utilities

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Write;

/// Export format
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum ExportFormat {
    Csv,
    Json,
    JsonLines,
    Parquet,
    Avro,
    Sql,
    Xml,
}

/// Export options
#[derive(Clone, Debug)]
pub struct ExportOptions {
    pub format: ExportFormat,
    pub include_headers: bool,
    pub null_string: String,
    pub delimiter: char,
    pub quote: char,
    pub escape: char,
    pub date_format: String,
    pub timestamp_format: String,
    pub compression: Option<Compression>,
    pub chunk_size: usize,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum Compression {
    Gzip,
    Zstd,
    Lz4,
    Snappy,
}

impl Default for ExportOptions {
    fn default() -> Self {
        Self {
            format: ExportFormat::Csv,
            include_headers: true,
            null_string: "".to_string(),
            delimiter: ',',
            quote: '"',
            escape: '\\',
            date_format: "%Y-%m-%d".to_string(),
            timestamp_format: "%Y-%m-%d %H:%M:%S".to_string(),
            compression: None,
            chunk_size: 10000,
        }
    }
}

/// Data exporter
pub struct Exporter;

impl Exporter {
    /// Export rows to CSV
    pub fn to_csv(rows: &[serde_json::Value], options: &ExportOptions) -> String {
        let mut output = String::new();

        if rows.is_empty() {
            return output;
        }

        // Get headers
        let headers: Vec<String> = rows
            .first()
            .and_then(|r| r.as_object())
            .map(|o| o.keys().cloned().collect())
            .unwrap_or_default();

        // Write headers
        if options.include_headers {
            output.push_str(&headers.join(&options.delimiter.to_string()));
            output.push('\n');
        }

        // Write rows
        for row in rows {
            if let Some(obj) = row.as_object() {
                let values: Vec<String> = headers
                    .iter()
                    .map(|h| {
                        obj.get(h)
                            .map(|v| Self::format_value(v, options))
                            .unwrap_or_else(|| options.null_string.clone())
                    })
                    .collect();
                output.push_str(&values.join(&options.delimiter.to_string()));
                output.push('\n');
            }
        }

        output
    }

    /// Export rows to JSON
    pub fn to_json(rows: &[serde_json::Value], pretty: bool) -> String {
        if pretty {
            serde_json::to_string_pretty(rows).unwrap_or_default()
        } else {
            serde_json::to_string(rows).unwrap_or_default()
        }
    }

    /// Export rows to JSON Lines
    pub fn to_jsonlines(rows: &[serde_json::Value]) -> String {
        rows.iter()
            .map(|r| serde_json::to_string(r).unwrap_or_default())
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Export rows to SQL INSERT statements
    pub fn to_sql(rows: &[serde_json::Value], table: &str) -> String {
        let mut output = String::new();

        if rows.is_empty() {
            return output;
        }

        let headers: Vec<String> = rows
            .first()
            .and_then(|r| r.as_object())
            .map(|o| o.keys().cloned().collect())
            .unwrap_or_default();

        for row in rows {
            if let Some(obj) = row.as_object() {
                let values: Vec<String> = headers
                    .iter()
                    .map(|h| {
                        obj.get(h)
                            .map(|v| Self::format_sql_value(v))
                            .unwrap_or_else(|| "NULL".to_string())
                    })
                    .collect();

                output.push_str(&format!(
                    "INSERT INTO {} ({}) VALUES ({});\n",
                    table,
                    headers.join(", "),
                    values.join(", ")
                ));
            }
        }

        output
    }

    /// Export rows to XML
    pub fn to_xml(rows: &[serde_json::Value], root: &str, row_element: &str) -> String {
        let mut output = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<{}>\n", root);

        for row in rows {
            output.push_str(&format!("  <{}>\n", row_element));
            if let Some(obj) = row.as_object() {
                for (key, value) in obj {
                    let text = match value {
                        serde_json::Value::Null => String::new(),
                        serde_json::Value::String(s) => Self::xml_escape(s),
                        _ => value.to_string(),
                    };
                    output.push_str(&format!("    <{}>{}</{}>\n", key, text, key));
                }
            }
            output.push_str(&format!("  </{}>\n", row_element));
        }

        output.push_str(&format!("</{}>\n", root));
        output
    }

    fn format_value(value: &serde_json::Value, options: &ExportOptions) -> String {
        match value {
            serde_json::Value::Null => options.null_string.clone(),
            serde_json::Value::String(s) => {
                if s.contains(options.delimiter) || s.contains(options.quote) || s.contains('\n') {
                    format!(
                        "{}{}{}",
                        options.quote,
                        s.replace(
                            options.quote,
                            &format!("{}{}", options.escape, options.quote)
                        ),
                        options.quote
                    )
                } else {
                    s.clone()
                }
            }
            serde_json::Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
            _ => value.to_string(),
        }
    }

    fn format_sql_value(value: &serde_json::Value) -> String {
        match value {
            serde_json::Value::Null => "NULL".to_string(),
            serde_json::Value::String(s) => format!("'{}'", s.replace('\'', "''")),
            serde_json::Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
            _ => value.to_string(),
        }
    }

    fn xml_escape(s: &str) -> String {
        s.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;")
            .replace('\'', "&apos;")
    }

    /// Export to format
    pub fn export(rows: &[serde_json::Value], options: &ExportOptions, table: &str) -> String {
        match options.format {
            ExportFormat::Csv => Self::to_csv(rows, options),
            ExportFormat::Json => Self::to_json(rows, true),
            ExportFormat::JsonLines => Self::to_jsonlines(rows),
            ExportFormat::Sql => Self::to_sql(rows, table),
            ExportFormat::Xml => Self::to_xml(rows, "data", "row"),
            _ => Self::to_json(rows, false),
        }
    }
}

/// Export a registered table directly from `MiracleEngine` into raw bytes and
/// its HTTP content type.
///
/// Supports `Csv`, `Json`, `JsonLines`, and `Parquet`.
pub async fn export_table_to_bytes(
    engine: &crate::engine::MiracleEngine,
    table: &str,
    format: ExportFormat,
) -> Result<(Vec<u8>, &'static str), String> {
    let escaped_table = table.replace('"', "\"\"");
    let sql = format!("SELECT * FROM \"{}\"", escaped_table);
    let df = engine.query(&sql).await.map_err(|e| e.to_string())?;
    let arrow_schema = std::sync::Arc::new(df.schema().as_arrow().clone());
    let batches = df.collect().await.map_err(|e| e.to_string())?;
    let schema = batches
        .first()
        .map(|b| b.schema())
        .unwrap_or(arrow_schema);

    match format {
        ExportFormat::Csv => {
            let mut buf = Vec::new();
            {
                let mut writer = arrow::csv::WriterBuilder::new()
                    .with_header(true)
                    .build(&mut buf);
                if batches.is_empty() {
                    let empty = arrow::record_batch::RecordBatch::new_empty(schema);
                    writer.write(&empty).map_err(|e| e.to_string())?;
                } else {
                    for batch in &batches {
                        writer.write(batch).map_err(|e| e.to_string())?;
                    }
                }
            }
            Ok((buf, "text/csv; charset=utf-8"))
        }
        ExportFormat::Json => {
            let mut buf = Vec::new();
            let refs: Vec<&arrow::record_batch::RecordBatch> = batches.iter().collect();
            {
                let mut writer = arrow::json::ArrayWriter::new(&mut buf);
                writer.write_batches(&refs).map_err(|e| e.to_string())?;
                writer.finish().map_err(|e| e.to_string())?;
            }
            if buf.is_empty() {
                buf.extend_from_slice(b"[]");
            }
            Ok((buf, "application/json"))
        }
        ExportFormat::JsonLines => {
            let mut buf = Vec::new();
            let refs: Vec<&arrow::record_batch::RecordBatch> = batches.iter().collect();
            {
                let mut writer = arrow::json::LineDelimitedWriter::new(&mut buf);
                writer.write_batches(&refs).map_err(|e| e.to_string())?;
                writer.finish().map_err(|e| e.to_string())?;
            }
            Ok((buf, "application/x-ndjson"))
        }
        ExportFormat::Parquet => {
            let mut buf = Vec::new();
            let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None)
                .map_err(|e| e.to_string())?;
            for batch in &batches {
                writer.write(batch).map_err(|e| e.to_string())?;
            }
            writer.close().map_err(|e| e.to_string())?;
            Ok((buf, "application/vnd.apache.parquet"))
        }
        other => Err(format!("Unsupported export format: {:?}", other)),
    }
}

/// Export job
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExportJob {
    pub id: String,
    pub query: String,
    pub format: ExportFormat,
    pub destination: String,
    pub status: JobStatus,
    pub created_at: i64,
    pub completed_at: Option<i64>,
    pub rows_exported: u64,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum JobStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_csv_export() {
        let rows = vec![
            serde_json::json!({"name": "Alice", "age": 30}),
            serde_json::json!({"name": "Bob", "age": 25}),
        ];
        let csv = Exporter::to_csv(&rows, &ExportOptions::default());
        assert!(csv.contains("Alice"));
        assert!(csv.contains("Bob"));
    }

    #[test]
    fn test_sql_export() {
        let rows = vec![serde_json::json!({"id": 1, "name": "Test"})];
        let sql = Exporter::to_sql(&rows, "users");
        assert!(sql.contains("INSERT INTO users"));
    }

    async fn setup_export_test_engine(table_name: &str) -> crate::engine::MiracleEngine {
        use arrow::array::{Int32Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use datafusion::datasource::MemTable;
        use std::sync::Arc;

        let engine = crate::engine::MiracleEngine::new().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["Alice", "Bob"])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table(table_name, Arc::new(table))
            .unwrap();
        engine
    }

    #[tokio::test]
    async fn test_export_table_to_bytes_csv() {
        let engine = setup_export_test_engine("export_csv_items").await;
        let (bytes, content_type) =
            export_table_to_bytes(&engine, "export_csv_items", ExportFormat::Csv)
                .await
                .unwrap();
        assert_eq!(content_type, "text/csv; charset=utf-8");
        let text = String::from_utf8(bytes).unwrap();
        let mut lines = text.lines();
        assert_eq!(lines.next(), Some("id,name"));
        assert_eq!(lines.next(), Some("1,Alice"));
        assert_eq!(lines.next(), Some("2,Bob"));
    }

    #[tokio::test]
    async fn test_export_table_to_bytes_json() {
        let engine = setup_export_test_engine("export_json_items").await;
        let (bytes, content_type) =
            export_table_to_bytes(&engine, "export_json_items", ExportFormat::Json)
                .await
                .unwrap();
        assert_eq!(content_type, "application/json");
        let parsed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let arr = parsed.as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["id"], 1);
        assert_eq!(arr[0]["name"], "Alice");
        assert_eq!(arr[1]["id"], 2);
        assert_eq!(arr[1]["name"], "Bob");
    }

    #[tokio::test]
    async fn test_export_table_to_bytes_jsonlines() {
        let engine = setup_export_test_engine("export_ndjson_items").await;
        let (bytes, content_type) =
            export_table_to_bytes(&engine, "export_ndjson_items", ExportFormat::JsonLines)
                .await
                .unwrap();
        assert_eq!(content_type, "application/x-ndjson");
        let text = String::from_utf8(bytes).unwrap();
        let rows: Vec<serde_json::Value> = text
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["name"], "Alice");
        assert_eq!(rows[1]["name"], "Bob");
    }

    #[tokio::test]
    async fn test_export_table_to_bytes_parquet() {
        let engine = setup_export_test_engine("export_parquet_items").await;
        let (bytes, content_type) =
            export_table_to_bytes(&engine, "export_parquet_items", ExportFormat::Parquet)
                .await
                .unwrap();
        assert_eq!(content_type, "application/vnd.apache.parquet");
        assert!(bytes.len() >= 8);
        assert_eq!(&bytes[..4], b"PAR1");
        assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");
    }

    #[tokio::test]
    async fn test_export_table_to_bytes_empty_and_unsupported() {
        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;
        use std::sync::Arc;

        let engine = crate::engine::MiracleEngine::new().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let empty_table = MemTable::try_new(schema, vec![]).unwrap();
        engine
            .ctx
            .register_table("export_empty", Arc::new(empty_table))
            .unwrap();

        let (csv_bytes, _) =
            export_table_to_bytes(&engine, "export_empty", ExportFormat::Csv)
                .await
                .unwrap();
        assert_eq!(String::from_utf8(csv_bytes).unwrap().trim(), "id,name");

        let (json_bytes, _) =
            export_table_to_bytes(&engine, "export_empty", ExportFormat::Json)
                .await
                .unwrap();
        assert_eq!(json_bytes, b"[]");

        let (pq_bytes, _) =
            export_table_to_bytes(&engine, "export_empty", ExportFormat::Parquet)
                .await
                .unwrap();
        assert!(pq_bytes.len() >= 8);
        assert_eq!(&pq_bytes[..4], b"PAR1");
        assert_eq!(&pq_bytes[pq_bytes.len() - 4..], b"PAR1");

        let err = export_table_to_bytes(&engine, "export_empty", ExportFormat::Avro)
            .await
            .unwrap_err();
        assert!(err.contains("Unsupported export format"));
    }
}
