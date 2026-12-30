//! Materialized View Module - Materialized view management
//!
//! Also provides OLAP helpers (ROLLUP, CUBE, window functions) via the
//! `olap` submodule.

pub mod olap;
pub use olap::{
    cube_combinations, rollup_combinations, FrameBound, FrameUnit, GroupingSets, OlapAggregation,
    OlapFunction, WindowFrame, WindowSpec,
};

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::RwLock;

/// Materialized view definition
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MaterializedView {
    pub name: String,
    pub schema: String,
    pub query: String,
    pub columns: Vec<MViewColumn>,
    pub owner: String,
    pub tablespace: Option<String>,
    pub with_data: bool,
    pub created_at: i64,
    pub last_refresh: Option<i64>,
    pub row_count: u64,
    pub size_bytes: u64,
    pub indexes: Vec<String>,
    pub refresh_policy: Option<RefreshPolicy>,
}

/// Materialized view column
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MViewColumn {
    pub name: String,
    pub data_type: String,
    pub position: u32,
}

/// Refresh policy
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefreshPolicy {
    pub auto_refresh: bool,
    pub refresh_interval_seconds: u64,
    pub concurrent: bool,
    pub on_commit: bool,
}

impl Default for RefreshPolicy {
    fn default() -> Self {
        Self {
            auto_refresh: false,
            refresh_interval_seconds: 3600,
            concurrent: false,
            on_commit: false,
        }
    }
}

impl MaterializedView {
    pub fn new(schema: &str, name: &str, query: &str) -> Self {
        Self {
            name: name.to_string(),
            schema: schema.to_string(),
            query: query.to_string(),
            columns: vec![],
            owner: "postgres".to_string(),
            tablespace: None,
            with_data: true,
            created_at: chrono::Utc::now().timestamp(),
            last_refresh: None,
            row_count: 0,
            size_bytes: 0,
            indexes: vec![],
            refresh_policy: None,
        }
    }

    pub fn without_data(mut self) -> Self {
        self.with_data = false;
        self
    }

    pub fn with_tablespace(mut self, tablespace: &str) -> Self {
        self.tablespace = Some(tablespace.to_string());
        self
    }

    pub fn with_refresh_policy(mut self, policy: RefreshPolicy) -> Self {
        self.refresh_policy = Some(policy);
        self
    }

    pub fn full_name(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }

    /// Check if refresh is needed based on policy
    pub fn needs_refresh(&self) -> bool {
        if let Some(ref policy) = self.refresh_policy {
            if !policy.auto_refresh {
                return false;
            }

            if let Some(last_refresh) = self.last_refresh {
                let now = chrono::Utc::now().timestamp();
                let elapsed = now - last_refresh;
                return elapsed >= policy.refresh_interval_seconds as i64;
            }

            return true; // Never refreshed
        }

        false
    }
}

/// Refresh options
#[derive(Clone, Debug, Default)]
pub struct RefreshOptions {
    pub concurrent: bool,
    pub with_data: bool,
}

/// Materialized view manager
pub struct MaterializedViewManager {
    mviews: RwLock<HashMap<String, MaterializedView>>,
}

impl MaterializedViewManager {
    pub fn new() -> Self {
        Self {
            mviews: RwLock::new(HashMap::new()),
        }
    }

    /// Create a materialized view
    pub async fn create(&self, mview: MaterializedView) -> Result<(), String> {
        let mut mviews = self.mviews.write().await;
        let key = mview.full_name();

        if mviews.contains_key(&key) {
            return Err(format!("Materialized view {} already exists", key));
        }

        mviews.insert(key, mview);
        Ok(())
    }

    /// Drop a materialized view
    pub async fn drop(&self, schema: &str, name: &str) -> Result<(), String> {
        let mut mviews = self.mviews.write().await;
        let key = format!("{}.{}", schema, name);

        mviews
            .remove(&key)
            .ok_or_else(|| format!("Materialized view {} not found", key))?;
        Ok(())
    }

    /// Get a materialized view
    pub async fn get(&self, schema: &str, name: &str) -> Option<MaterializedView> {
        let mviews = self.mviews.read().await;
        let key = format!("{}.{}", schema, name);
        mviews.get(&key).cloned()
    }

    /// List materialized views
    pub async fn list(&self, schema: Option<&str>) -> Vec<MaterializedView> {
        let mviews = self.mviews.read().await;
        mviews
            .values()
            .filter(|mv| schema.map(|s| mv.schema == s).unwrap_or(true))
            .cloned()
            .collect()
    }

    /// Refresh a materialized view
    pub async fn refresh(
        &self,
        schema: &str,
        name: &str,
        options: RefreshOptions,
    ) -> Result<RefreshResult, String> {
        let mut mviews = self.mviews.write().await;
        let key = format!("{}.{}", schema, name);

        let mview = mviews
            .get_mut(&key)
            .ok_or_else(|| format!("Materialized view {} not found", key))?;

        let start_time = std::time::Instant::now();

        // In production: execute query and populate data
        mview.last_refresh = Some(chrono::Utc::now().timestamp());
        mview.row_count = 1000; // Simulated
        mview.size_bytes = 50000; // Simulated

        Ok(RefreshResult {
            mview_name: key,
            rows_inserted: mview.row_count,
            duration_ms: start_time.elapsed().as_millis() as u64,
            concurrent: options.concurrent,
        })
    }

    /// Refresh a materialized view by executing its SQL query against the engine
    /// and recording real row count and memory size metrics.
    pub async fn refresh_with_engine(
        &self,
        schema: &str,
        name: &str,
        engine: &crate::engine::MiracleEngine,
    ) -> Result<MaterializedView, String> {
        let key = format!("{}.{}", schema, name);

        let query = {
            let mviews = self.mviews.read().await;
            mviews
                .get(&key)
                .map(|mv| mv.query.clone())
                .ok_or_else(|| format!("Materialized view {} not found", key))?
        };

        let batches = engine
            .query(&query)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;

        let row_count: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let size_bytes: u64 = batches
            .iter()
            .map(|b| b.get_array_memory_size() as u64)
            .sum();

        let mut mviews = self.mviews.write().await;
        let mview = mviews
            .get_mut(&key)
            .ok_or_else(|| format!("Materialized view {} not found", key))?;

        mview.last_refresh = Some(chrono::Utc::now().timestamp());
        mview.row_count = row_count;
        mview.size_bytes = size_bytes;

        Ok(mview.clone())
    }

    /// Get views that need refresh
    pub async fn get_needing_refresh(&self) -> Vec<MaterializedView> {
        let mviews = self.mviews.read().await;
        mviews
            .values()
            .filter(|mv| mv.needs_refresh())
            .cloned()
            .collect()
    }

    /// Update statistics
    pub async fn update_stats(&self, schema: &str, name: &str, row_count: u64, size_bytes: u64) {
        let mut mviews = self.mviews.write().await;
        let key = format!("{}.{}", schema, name);

        if let Some(mview) = mviews.get_mut(&key) {
            mview.row_count = row_count;
            mview.size_bytes = size_bytes;
        }
    }
}

impl Default for MaterializedViewManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Refresh result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefreshResult {
    pub mview_name: String,
    pub rows_inserted: u64,
    pub duration_ms: u64,
    pub concurrent: bool,
}

/// Convenience alias – shorter name used by the Wave 2 OLAP task and external
/// callers that prefer the abbreviated form.
pub type MatViewManager = MaterializedViewManager;

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use std::sync::Arc;

    #[tokio::test]
    async fn test_refresh_with_engine_records_real_row_count_and_size() {
        let engine = crate::engine::MiracleEngine::new().await.unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("mv_items", Arc::new(table))
            .unwrap();

        let manager = MaterializedViewManager::new();
        let mv = MaterializedView::new("public", "mv_items_view", "SELECT id, name FROM mv_items");
        manager.create(mv).await.unwrap();

        let refreshed = manager
            .refresh_with_engine("public", "mv_items_view", &engine)
            .await
            .unwrap();

        assert_eq!(refreshed.row_count, 3);
        assert!(refreshed.size_bytes > 0);
        assert_ne!(refreshed.row_count, 1000);
        assert_ne!(refreshed.size_bytes, 50000);
        assert!(refreshed.last_refresh.is_some());

        let stored = manager.get("public", "mv_items_view").await.unwrap();
        assert_eq!(stored.row_count, 3);
        assert_eq!(stored.size_bytes, refreshed.size_bytes);
        assert_eq!(stored.last_refresh, refreshed.last_refresh);
    }
}
