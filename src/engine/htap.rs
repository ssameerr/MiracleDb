use crate::engine::table_provider::{HeapTableProvider, LanceTableProvider};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatchIterator;
use async_trait::async_trait;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use lance::dataset::{Dataset, WriteMode, WriteParams};
use std::any::Any;
use std::sync::Arc; // Or generic providers

/// Hybrid Table Provider for HTAP
/// Routes scan requests to either Row Store (Heap) or Column Store (Lance/Parquet)
pub struct HybridTableProvider {
    row_store: Arc<HeapTableProvider>,
    col_store: Option<Arc<dyn TableProvider>>, // Parquet or Lance
    threshold_ratio: f32, // Ratio of columns projected to trigger Row Store (e.g. 0.5)
}

impl HybridTableProvider {
    pub fn new(
        row_store: Arc<HeapTableProvider>,
        col_store: Option<Arc<dyn TableProvider>>,
    ) -> Self {
        Self {
            row_store,
            col_store,
            threshold_ratio: 0.5,
        }
    }
}

#[async_trait]
impl TableProvider for HybridTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.row_store.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // HTAP Routing Logic
        let use_col_store = if let Some(cols) = projection {
            let total_cols = self.schema().fields().len();
            let ratio = cols.len() as f32 / total_cols as f32;

            // If selecting few columns (Analytics) and we have a col store -> Use Column Store
            // AND we presume Column Store is up to date (sync is real-time).
            ratio < self.threshold_ratio && self.col_store.is_some()
        } else {
            // Select * -> Row Store usually faster for full row retrieval if row store is specialized
            false
        };

        if use_col_store {
            tracing::info!("HTAP Routing: OLAP Query -> Column Store");
            if let Some(col_provider) = &self.col_store {
                return col_provider.scan(state, projection, filters, limit).await;
            }
        }

        tracing::info!("HTAP Routing: OLTP Query -> Row Store");
        self.row_store.scan(state, projection, filters, limit).await
    }

    async fn insert_into(
        &self,
        state: &dyn datafusion::catalog::Session,
        input: Arc<dyn ExecutionPlan>,
        overwrite: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Writes always go to Row Store (Transaction Manager)
        tracing::info!("HTAP Routing: Write -> Row Store");
        self.row_store.insert_into(state, input, overwrite).await
    }
}

/// Write destination for HTAP routing.
#[derive(Debug, Clone, PartialEq)]
pub enum WriteDestination {
    /// OLTP row store (default for writes).
    RowStore,
    /// Dual-write to both stores.
    Both,
}

/// Read source for HTAP routing.
#[derive(Debug, Clone, PartialEq)]
pub enum ReadSource {
    /// Row store — used for point lookups and OLTP queries.
    RowStore,
    /// Column store — used for analytical / aggregation queries.
    ColumnStore,
}

/// Routes reads and writes to the correct storage engine for HTAP workloads.
pub struct HtapRouter {
    /// Fraction of total columns that triggers a column-store read.
    olap_column_threshold: f32,
}

impl HtapRouter {
    pub fn new() -> Self {
        Self {
            olap_column_threshold: 0.5,
        }
    }

    /// Decide where to send a write operation.
    pub fn route_write(&self) -> WriteDestination {
        WriteDestination::RowStore
    }

    /// Decide which store to read from based on column projection ratio.
    ///
    /// * `projected_cols` — number of columns selected in the query.
    /// * `total_cols` — total columns in the table schema.
    pub fn route_read(&self, projected_cols: usize, total_cols: usize) -> ReadSource {
        if total_cols == 0 {
            return ReadSource::RowStore;
        }
        let ratio = projected_cols as f32 / total_cols as f32;
        if ratio < self.olap_column_threshold {
            ReadSource::ColumnStore
        } else {
            ReadSource::RowStore
        }
    }
}

impl Default for HtapRouter {
    fn default() -> Self {
        Self::new()
    }
}

/// HTAP Sync Manager
/// Handles background replication from Row Store to Column Store
pub struct HTAPSyncManager {
    row_store: Arc<HeapTableProvider>,
    col_store_path: String,
}

impl HTAPSyncManager {
    pub fn new(row_store: Arc<HeapTableProvider>, col_store_path: &str) -> Self {
        Self {
            row_store,
            col_store_path: col_store_path.to_string(),
        }
    }

    /// Replicate rows from Row Store to Column Store via a snapshot overwrite.
    /// In a real system, this would track WAL LSN or XID watermarks.
    pub async fn replicate(&self) -> Result<usize> {
        tracing::info!("Starting HTAP replication to {}", self.col_store_path);

        let ctx = datafusion::prelude::SessionContext::new();
        let state = ctx.state();
        let plan = self.row_store.scan(&state, None, &[], None).await?;
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        if total_rows == 0 {
            tracing::info!(
                "HTAP Replication: Row Store is empty; skipping Lance write to {}",
                self.col_store_path
            );
            return Ok(0);
        }

        let schema = self.row_store.schema();
        let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
        let params = WriteParams {
            mode: WriteMode::Overwrite,
            ..Default::default()
        };
        Dataset::write(reader, &self.col_store_path, Some(params))
            .await
            .map_err(|e| DataFusionError::Execution(format!("HTAP Lance write failed: {}", e)))?;

        tracing::info!(
            "HTAP Replication: Wrote {} rows to Lance Dataset at {}",
            total_rows,
            self.col_store_path
        );

        Ok(total_rows)
    }

    /// Replicate rows from Row Store to Lance Column Store and register the dataset in `engine`.
    /// Skips registration when the Row Store is empty (`rows == 0`).
    pub async fn sync_and_register(
        &self,
        engine: &crate::engine::MiracleEngine,
        table_name: &str,
    ) -> datafusion::common::Result<usize> {
        let rows = self.replicate().await?;
        if rows > 0 {
            engine
                .register_lance(table_name, &self.col_store_path)
                .await?;
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_writes_go_to_row_store() {
        let router = HtapRouter::new();
        assert_eq!(router.route_write(), WriteDestination::RowStore);
    }

    #[test]
    fn test_olap_query_uses_column_store() {
        let router = HtapRouter::new();
        // 1 of 10 columns projected → analytical query
        assert_eq!(router.route_read(1, 10), ReadSource::ColumnStore);
    }

    #[test]
    fn test_oltp_query_uses_row_store() {
        let router = HtapRouter::new();
        // 8 of 10 columns projected → OLTP query
        assert_eq!(router.route_read(8, 10), ReadSource::RowStore);
    }

    #[test]
    fn test_full_scan_uses_row_store() {
        let router = HtapRouter::new();
        assert_eq!(router.route_read(10, 10), ReadSource::RowStore);
    }

    #[test]
    fn test_empty_schema_uses_row_store() {
        let router = HtapRouter::new();
        assert_eq!(router.route_read(0, 0), ReadSource::RowStore);
    }

    #[tokio::test]
    async fn test_htap_sync_replicates_real_rows_to_lance() {
        use crate::buffer::BufferPool;
        use crate::common::SimpleValue;
        use crate::smgr::{ForkNum, StorageManagerInterface};
        use arrow::datatypes::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let col_store_path = dir.path().join("col_store.lance");
        let col_store_str = col_store_path.to_str().unwrap();

        let smgr = Arc::new(StorageManagerInterface::new(dir.path().to_path_buf()));
        let buffer_pool = Arc::new(BufferPool::new(100, smgr.clone()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));

        let provider = Arc::new(HeapTableProvider::new(
            "htap_sync_test",
            schema,
            buffer_pool.clone(),
            None,
        ));
        let heap = provider.heap();

        // Pre-allocate block 0 for the heap (Storage Manager limitation workaround)
        let empty_page = [0u8; 8192];
        smgr.extend(&heap.rel_file_node, ForkNum::Main, &empty_page)
            .await
            .unwrap();

        // Insert 2 real rows directly into the HeapRelation (visible when tx_manager is None)
        for (id, name) in [(1i64, "alpha"), (2i64, "beta")] {
            let encoded = bincode::serialize(&vec![
                SimpleValue::Int(id),
                SimpleValue::String(name.to_string()),
            ])
            .unwrap();
            heap.insert(1, encoded).await.unwrap();
        }
        buffer_pool.flush().await;

        let sync_mgr = HTAPSyncManager::new(provider, col_store_str);
        let synced = sync_mgr.replicate().await.unwrap();
        assert_eq!(synced, 2);

        let dataset = Dataset::open(col_store_str).await.unwrap();
        assert_eq!(dataset.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_htap_sync_and_register_queryable() {
        use crate::buffer::BufferPool;
        use crate::common::SimpleValue;
        use crate::engine::{EngineConfig, MiracleEngine};
        use crate::smgr::{ForkNum, StorageManagerInterface};
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let heap_dir = dir.path().join("heap");
        let engine_dir = dir.path().join("engine");
        let col_store_path = dir.path().join("col_store.lance");
        std::fs::create_dir_all(&heap_dir).unwrap();
        std::fs::create_dir_all(&engine_dir).unwrap();
        let col_store_str = col_store_path.to_str().unwrap();

        let smgr = Arc::new(StorageManagerInterface::new(heap_dir));
        let buffer_pool = Arc::new(BufferPool::new(100, smgr.clone()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));

        let provider = Arc::new(HeapTableProvider::new(
            "htap_reg_test",
            schema,
            buffer_pool.clone(),
            None,
        ));
        let heap = provider.heap();

        let empty_page = [0u8; 8192];
        smgr.extend(&heap.rel_file_node, ForkNum::Main, &empty_page)
            .await
            .unwrap();

        for (id, name) in [(1i64, "one"), (2i64, "two"), (3i64, "three")] {
            let encoded = bincode::serialize(&vec![
                SimpleValue::Int(id),
                SimpleValue::String(name.to_string()),
            ])
            .unwrap();
            heap.insert(1, encoded).await.unwrap();
        }
        buffer_pool.flush().await;

        let engine = MiracleEngine::with_config(EngineConfig {
            data_dir: engine_dir.to_string_lossy().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

        let sync_mgr = HTAPSyncManager::new(provider, col_store_str);
        let synced = sync_mgr
            .sync_and_register(&engine, "htap_registered")
            .await
            .unwrap();
        assert_eq!(synced, 3);

        let batches = engine
            .query("SELECT COUNT(*) FROM htap_registered")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count_col.value(0), 3);
    }
}
