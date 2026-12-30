//! pg_catalog virtual tables for PostgreSQL client compatibility.
//!
//! Exposes pg_type, pg_namespace, pg_class, pg_attribute, and pg_database
//! as DataFusion table providers so that psql, JDBC, DBeaver, and other
//! PostgreSQL clients can introspect the database on connect.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, Int16Array, Int32Array, StringArray, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::catalog::SchemaProvider;
use datafusion::catalog::Session;
use datafusion::datasource::TableProvider;
use datafusion::logical_expr::TableType;
use datafusion::physical_plan::memory::MemoryExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;

// ─── PostgreSQL OID constants ────────────────────────────────────────────────

// Core type OIDs matching real PostgreSQL
const OID_BOOL: i32 = 16;
const OID_BYTEA: i32 = 17;
const OID_INT8: i32 = 20;
const OID_INT2: i32 = 21;
const OID_INT4: i32 = 23;
const OID_TEXT: i32 = 25;
const OID_OID: i32 = 26;
const OID_FLOAT4: i32 = 700;
const OID_FLOAT8: i32 = 701;
const OID_VARCHAR: i32 = 1043;
const OID_DATE: i32 = 1082;
const OID_TIMESTAMP: i32 = 1114;
const OID_TIMESTAMPTZ: i32 = 1184;
const OID_NUMERIC: i32 = 1700;
const OID_JSON: i32 = 114;
const OID_JSONB: i32 = 3802;

/// Namespace OID for pg_catalog
const NS_PG_CATALOG: i32 = 11;
/// Namespace OID for public
const NS_PUBLIC: i32 = 2200;

// ─── pg_type ─────────────────────────────────────────────────────────────────

fn pg_type_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("oid", DataType::Int32, false),
        Field::new("typname", DataType::Utf8, false),
        Field::new("typnamespace", DataType::Int32, false),
        Field::new("typlen", DataType::Int16, false),
        Field::new("typtype", DataType::Utf8, false),
        Field::new("typbasetype", DataType::Int32, false),
        Field::new("typnotnull", DataType::Boolean, false),
        Field::new("typinput", DataType::Utf8, false),
        Field::new("typoutput", DataType::Utf8, false),
    ]))
}

fn pg_type_batch() -> RecordBatch {
    // (oid, name, namespace, len, typtype, basetype, notnull, input_fn, output_fn)
    let types: Vec<(i32, &str, i32, i16, &str, i32, bool, &str, &str)> = vec![
        (
            OID_BOOL,
            "bool",
            NS_PG_CATALOG,
            1,
            "b",
            0,
            false,
            "boolin",
            "boolout",
        ),
        (
            OID_BYTEA,
            "bytea",
            NS_PG_CATALOG,
            -1,
            "b",
            0,
            false,
            "byteain",
            "byteaout",
        ),
        (
            OID_INT8,
            "int8",
            NS_PG_CATALOG,
            8,
            "b",
            0,
            false,
            "int8in",
            "int8out",
        ),
        (
            OID_INT2,
            "int2",
            NS_PG_CATALOG,
            2,
            "b",
            0,
            false,
            "int2in",
            "int2out",
        ),
        (
            OID_INT4,
            "int4",
            NS_PG_CATALOG,
            4,
            "b",
            0,
            false,
            "int4in",
            "int4out",
        ),
        (
            OID_TEXT,
            "text",
            NS_PG_CATALOG,
            -1,
            "b",
            0,
            false,
            "textin",
            "textout",
        ),
        (
            OID_OID,
            "oid",
            NS_PG_CATALOG,
            4,
            "b",
            0,
            false,
            "oidin",
            "oidout",
        ),
        (
            OID_FLOAT4,
            "float4",
            NS_PG_CATALOG,
            4,
            "b",
            0,
            false,
            "float4in",
            "float4out",
        ),
        (
            OID_FLOAT8,
            "float8",
            NS_PG_CATALOG,
            8,
            "b",
            0,
            false,
            "float8in",
            "float8out",
        ),
        (
            OID_VARCHAR,
            "varchar",
            NS_PG_CATALOG,
            -1,
            "b",
            0,
            false,
            "varcharin",
            "varcharout",
        ),
        (
            OID_DATE,
            "date",
            NS_PG_CATALOG,
            4,
            "b",
            0,
            false,
            "date_in",
            "date_out",
        ),
        (
            OID_TIMESTAMP,
            "timestamp",
            NS_PG_CATALOG,
            8,
            "b",
            0,
            false,
            "timestamp_in",
            "timestamp_out",
        ),
        (
            OID_TIMESTAMPTZ,
            "timestamptz",
            NS_PG_CATALOG,
            8,
            "b",
            0,
            false,
            "timestamptz_in",
            "timestamptz_out",
        ),
        (
            OID_NUMERIC,
            "numeric",
            NS_PG_CATALOG,
            -1,
            "b",
            0,
            false,
            "numeric_in",
            "numeric_out",
        ),
        (
            OID_JSON,
            "json",
            NS_PG_CATALOG,
            -1,
            "b",
            0,
            false,
            "json_in",
            "json_out",
        ),
        (
            OID_JSONB,
            "jsonb",
            NS_PG_CATALOG,
            -1,
            "b",
            0,
            false,
            "jsonb_in",
            "jsonb_out",
        ),
    ];

    let oids: Vec<i32> = types.iter().map(|t| t.0).collect();
    let names: Vec<&str> = types.iter().map(|t| t.1).collect();
    let namespaces: Vec<i32> = types.iter().map(|t| t.2).collect();
    let lens: Vec<i16> = types.iter().map(|t| t.3).collect();
    let typtypes: Vec<&str> = types.iter().map(|t| t.4).collect();
    let basetypes: Vec<i32> = types.iter().map(|t| t.5).collect();
    let notnulls: Vec<bool> = types.iter().map(|t| t.6).collect();
    let inputs: Vec<&str> = types.iter().map(|t| t.7).collect();
    let outputs: Vec<&str> = types.iter().map(|t| t.8).collect();

    RecordBatch::try_new(
        pg_type_schema(),
        vec![
            Arc::new(Int32Array::from(oids)) as ArrayRef,
            Arc::new(StringArray::from(names)) as ArrayRef,
            Arc::new(Int32Array::from(namespaces)) as ArrayRef,
            Arc::new(Int16Array::from(lens)) as ArrayRef,
            Arc::new(StringArray::from(typtypes)) as ArrayRef,
            Arc::new(Int32Array::from(basetypes)) as ArrayRef,
            Arc::new(BooleanArray::from(notnulls)) as ArrayRef,
            Arc::new(StringArray::from(inputs)) as ArrayRef,
            Arc::new(StringArray::from(outputs)) as ArrayRef,
        ],
    )
    .expect("pg_type batch creation should not fail")
}

// ─── pg_namespace ────────────────────────────────────────────────────────────

fn pg_namespace_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("oid", DataType::Int32, false),
        Field::new("nspname", DataType::Utf8, false),
        Field::new("nspowner", DataType::Int32, false),
    ]))
}

fn pg_namespace_batch() -> RecordBatch {
    RecordBatch::try_new(
        pg_namespace_schema(),
        vec![
            Arc::new(Int32Array::from(vec![NS_PG_CATALOG, NS_PUBLIC])) as ArrayRef,
            Arc::new(StringArray::from(vec!["pg_catalog", "public"])) as ArrayRef,
            Arc::new(Int32Array::from(vec![10, 10])) as ArrayRef, // owner = bootstrap superuser
        ],
    )
    .expect("pg_namespace batch creation should not fail")
}

// ─── pg_database ─────────────────────────────────────────────────────────────

fn pg_database_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("oid", DataType::Int32, false),
        Field::new("datname", DataType::Utf8, false),
        Field::new("datdba", DataType::Int32, false),
        Field::new("encoding", DataType::Int32, false),
        Field::new("datcollate", DataType::Utf8, false),
        Field::new("datctype", DataType::Utf8, false),
        Field::new("datistemplate", DataType::Boolean, false),
        Field::new("datallowconn", DataType::Boolean, false),
    ]))
}

fn pg_database_batch() -> RecordBatch {
    RecordBatch::try_new(
        pg_database_schema(),
        vec![
            Arc::new(Int32Array::from(vec![16384])) as ArrayRef,
            Arc::new(StringArray::from(vec!["miracledb"])) as ArrayRef,
            Arc::new(Int32Array::from(vec![10])) as ArrayRef,
            Arc::new(Int32Array::from(vec![6])) as ArrayRef, // UTF8
            Arc::new(StringArray::from(vec!["en_US.UTF-8"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["en_US.UTF-8"])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![false])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
        ],
    )
    .expect("pg_database batch creation should not fail")
}

// ─── pg_class (empty initially, populated from engine tables) ────────────────

fn pg_class_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("oid", DataType::Int32, false),
        Field::new("relname", DataType::Utf8, false),
        Field::new("relnamespace", DataType::Int32, false),
        Field::new("relkind", DataType::Utf8, false), // 'r' = table, 'v' = view, 'i' = index
        Field::new("relowner", DataType::Int32, false),
        Field::new("reltuples", DataType::Float64, false),
        Field::new("relhasindex", DataType::Boolean, false),
        Field::new("relpersistence", DataType::Utf8, false), // 'p' = permanent
    ]))
}

fn pg_class_empty_batch() -> RecordBatch {
    RecordBatch::try_new(
        pg_class_schema(),
        vec![
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef,
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef,
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Arc::new(arrow::array::Float64Array::from(Vec::<f64>::new())) as ArrayRef,
            Arc::new(BooleanArray::from(Vec::<bool>::new())) as ArrayRef,
            Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef,
        ],
    )
    .expect("pg_class empty batch creation should not fail")
}

// ─── pg_attribute (empty initially) ──────────────────────────────────────────

fn pg_attribute_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("attrelid", DataType::Int32, false),
        Field::new("attname", DataType::Utf8, false),
        Field::new("atttypid", DataType::Int32, false),
        Field::new("attlen", DataType::Int16, false),
        Field::new("attnum", DataType::Int16, false),
        Field::new("attnotnull", DataType::Boolean, false),
        Field::new("atthasdef", DataType::Boolean, false),
        Field::new("attisdropped", DataType::Boolean, false),
    ]))
}

fn pg_attribute_empty_batch() -> RecordBatch {
    RecordBatch::try_new(
        pg_attribute_schema(),
        vec![
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef,
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Arc::new(Int16Array::from(Vec::<i16>::new())) as ArrayRef,
            Arc::new(Int16Array::from(Vec::<i16>::new())) as ArrayRef,
            Arc::new(BooleanArray::from(Vec::<bool>::new())) as ArrayRef,
            Arc::new(BooleanArray::from(Vec::<bool>::new())) as ArrayRef,
            Arc::new(BooleanArray::from(Vec::<bool>::new())) as ArrayRef,
        ],
    )
    .expect("pg_attribute empty batch creation should not fail")
}

// ─── pg_settings (for SHOW queries) ─────────────────────────────────────────

fn pg_settings_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("setting", DataType::Utf8, false),
        Field::new("unit", DataType::Utf8, true),
        Field::new("category", DataType::Utf8, false),
        Field::new("short_desc", DataType::Utf8, false),
    ]))
}

fn pg_settings_batch() -> RecordBatch {
    let settings: Vec<(&str, &str, Option<&str>, &str, &str)> = vec![
        ("server_version", "16.0", None, "Version", "Server version"),
        ("server_encoding", "UTF8", None, "Client", "Server encoding"),
        ("client_encoding", "UTF8", None, "Client", "Client encoding"),
        (
            "lc_collate",
            "en_US.UTF-8",
            None,
            "Locale",
            "Collation order locale",
        ),
        (
            "lc_ctype",
            "en_US.UTF-8",
            None,
            "Locale",
            "Character classification locale",
        ),
        ("is_superuser", "on", None, "Auth", "Is superuser"),
        (
            "standard_conforming_strings",
            "on",
            None,
            "Compat",
            "Backslash quoting",
        ),
        ("TimeZone", "UTC", None, "Locale", "Timezone"),
        (
            "integer_datetimes",
            "on",
            None,
            "Preset",
            "Integer datetime format",
        ),
        (
            "IntervalStyle",
            "postgres",
            None,
            "Client",
            "Interval output format",
        ),
        (
            "max_connections",
            "100",
            None,
            "Connections",
            "Max connections",
        ),
        (
            "DateStyle",
            "ISO, MDY",
            None,
            "Client",
            "Date display format",
        ),
        (
            "search_path",
            "\"$user\", public",
            None,
            "Client",
            "Schema search path",
        ),
        (
            "default_transaction_isolation",
            "read committed",
            None,
            "Client",
            "Default transaction isolation",
        ),
    ];

    let names: Vec<&str> = settings.iter().map(|s| s.0).collect();
    let values: Vec<&str> = settings.iter().map(|s| s.1).collect();
    let units: Vec<Option<&str>> = settings.iter().map(|s| s.2).collect();
    let categories: Vec<&str> = settings.iter().map(|s| s.3).collect();
    let descs: Vec<&str> = settings.iter().map(|s| s.4).collect();

    RecordBatch::try_new(
        pg_settings_schema(),
        vec![
            Arc::new(StringArray::from(names)) as ArrayRef,
            Arc::new(StringArray::from(values)) as ArrayRef,
            Arc::new(StringArray::from(units)) as ArrayRef,
            Arc::new(StringArray::from(categories)) as ArrayRef,
            Arc::new(StringArray::from(descs)) as ArrayRef,
        ],
    )
    .expect("pg_settings batch creation should not fail")
}

// ─── Static table provider ──────────────────────────────────────────────────

/// A table provider that returns a fixed RecordBatch.
struct StaticTableProvider {
    schema: SchemaRef,
    batch: RecordBatch,
}

impl StaticTableProvider {
    fn new(batch: RecordBatch) -> Self {
        let schema = batch.schema();
        Self { schema, batch }
    }
}

#[async_trait]
impl TableProvider for StaticTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(MemoryExec::try_new(
            &[vec![self.batch.clone()]],
            self.schema.clone(),
            projection.cloned(),
        )?))
    }
}

// ─── PgCatalogSchema — DataFusion SchemaProvider ────────────────────────────

/// A DataFusion SchemaProvider exposing pg_catalog virtual tables.
pub struct PgCatalogSchema {
    tables: HashMap<String, Arc<dyn TableProvider>>,
}

impl PgCatalogSchema {
    pub fn new() -> Self {
        let mut tables: HashMap<String, Arc<dyn TableProvider>> = HashMap::new();

        tables.insert(
            "pg_type".into(),
            Arc::new(StaticTableProvider::new(pg_type_batch())),
        );
        tables.insert(
            "pg_namespace".into(),
            Arc::new(StaticTableProvider::new(pg_namespace_batch())),
        );
        tables.insert(
            "pg_database".into(),
            Arc::new(StaticTableProvider::new(pg_database_batch())),
        );
        tables.insert(
            "pg_class".into(),
            Arc::new(StaticTableProvider::new(pg_class_empty_batch())),
        );
        tables.insert(
            "pg_attribute".into(),
            Arc::new(StaticTableProvider::new(pg_attribute_empty_batch())),
        );
        tables.insert(
            "pg_settings".into(),
            Arc::new(StaticTableProvider::new(pg_settings_batch())),
        );

        Self { tables }
    }
}

#[async_trait]
impl SchemaProvider for PgCatalogSchema {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn table_names(&self) -> Vec<String> {
        self.tables.keys().cloned().collect()
    }

    async fn table(&self, name: &str) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        Ok(self.tables.get(name).cloned())
    }

    fn table_exist(&self, name: &str) -> bool {
        self.tables.contains_key(name)
    }
}

// ─── Registration helper ────────────────────────────────────────────────────

/// Register the pg_catalog schema on the default DataFusion catalog.
///
/// Call this during engine initialization after creating the SessionContext.
pub fn register_pg_catalog(ctx: &datafusion::prelude::SessionContext) {
    if let Some(catalog) = ctx.catalog("datafusion") {
        catalog
            .register_schema("pg_catalog", Arc::new(PgCatalogSchema::new()))
            .ok();
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    #[tokio::test]
    async fn test_pg_type_has_rows() {
        let ctx = SessionContext::new();
        register_pg_catalog(&ctx);

        let df = ctx
            .sql("SELECT oid, typname FROM pg_catalog.pg_type")
            .await
            .unwrap();
        let batches = df.collect().await.unwrap();
        assert!(!batches.is_empty());
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert!(
            total_rows >= 16,
            "expected at least 16 types, got {total_rows}"
        );
    }

    #[tokio::test]
    async fn test_pg_namespace_has_public() {
        let ctx = SessionContext::new();
        register_pg_catalog(&ctx);

        let df = ctx
            .sql("SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname = 'public'")
            .await
            .unwrap();
        let batches = df.collect().await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 1);
    }

    #[tokio::test]
    async fn test_pg_database_has_miracledb() {
        let ctx = SessionContext::new();
        register_pg_catalog(&ctx);

        let df = ctx
            .sql("SELECT datname FROM pg_catalog.pg_database")
            .await
            .unwrap();
        let batches = df.collect().await.unwrap();
        let name_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(name_col.value(0), "miracledb");
    }

    #[tokio::test]
    async fn test_pg_settings_has_server_version() {
        let ctx = SessionContext::new();
        register_pg_catalog(&ctx);

        let df = ctx
            .sql("SELECT setting FROM pg_catalog.pg_settings WHERE name = 'server_version'")
            .await
            .unwrap();
        let batches = df.collect().await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 1);
    }

    #[tokio::test]
    async fn test_pg_class_exists_empty() {
        let ctx = SessionContext::new();
        register_pg_catalog(&ctx);

        let df = ctx.sql("SELECT * FROM pg_catalog.pg_class").await.unwrap();
        let batches = df.collect().await.unwrap();
        // Should work without error, even if empty
        assert!(batches.iter().all(|b| b.num_rows() == 0));
    }

    #[tokio::test]
    async fn test_pg_attribute_exists_empty() {
        let ctx = SessionContext::new();
        register_pg_catalog(&ctx);

        let df = ctx
            .sql("SELECT * FROM pg_catalog.pg_attribute")
            .await
            .unwrap();
        let batches = df.collect().await.unwrap();
        assert!(batches.iter().all(|b| b.num_rows() == 0));
    }

    #[tokio::test]
    async fn test_schema_provider_table_names() {
        let schema = PgCatalogSchema::new();
        let names = schema.table_names();
        assert!(names.contains(&"pg_type".to_string()));
        assert!(names.contains(&"pg_namespace".to_string()));
        assert!(names.contains(&"pg_database".to_string()));
        assert!(names.contains(&"pg_class".to_string()));
        assert!(names.contains(&"pg_attribute".to_string()));
        assert!(names.contains(&"pg_settings".to_string()));
    }
}
