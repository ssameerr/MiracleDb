//! Analyze Module - Table statistics collection

use arrow::array::{Array, Int64Array, UInt64Array};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use tokio::sync::RwLock;

/// Column statistics
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ColumnStats {
    pub column_name: String,
    pub null_fraction: f64,
    pub n_distinct: f64,
    pub avg_width: u32,
    pub most_common_vals: Vec<serde_json::Value>,
    pub most_common_freqs: Vec<f64>,
    pub histogram_bounds: Vec<serde_json::Value>,
    pub correlation: f64,
}

/// Table statistics
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TableStats {
    pub table_name: String,
    pub schema_name: String,
    pub row_count: u64,
    pub dead_tuples: u64,
    pub table_size_bytes: u64,
    pub index_size_bytes: u64,
    pub toast_size_bytes: u64,
    pub columns: Vec<ColumnStats>,
    pub last_analyze: Option<i64>,
    pub last_autoanalyze: Option<i64>,
    pub analyze_count: u64,
}

/// Analyze options
#[derive(Clone, Debug, Default)]
pub struct AnalyzeOptions {
    pub columns: Option<Vec<String>>,
    pub verbose: bool,
    pub skip_locked: bool,
    pub sample_size: Option<u32>,
}

/// Analyze result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AnalyzeResult {
    pub table: String,
    pub row_count: u64,
    pub pages_analyzed: u64,
    pub sample_size: u64,
    pub duration_ms: u64,
    pub columns_analyzed: u32,
}

/// Statistics collector
pub struct StatisticsCollector {
    stats: RwLock<HashMap<String, TableStats>>,
    default_statistics_target: u32,
}

impl StatisticsCollector {
    pub fn new() -> Self {
        Self {
            stats: RwLock::new(HashMap::new()),
            default_statistics_target: 100,
        }
    }

    /// Analyze a table
    pub async fn analyze(
        &self,
        schema: &str,
        table: &str,
        options: &AnalyzeOptions,
    ) -> AnalyzeResult {
        let now = chrono::Utc::now().timestamp();
        let key = format!("{}.{}", schema, table);

        // Simulate analysis
        let row_count = 10000; // Would be calculated
        let sample_size = options.sample_size.unwrap_or(30000).min(row_count as u32);

        let mut stats = self.stats.write().await;
        let table_stats = stats.entry(key.clone()).or_insert_with(|| TableStats {
            table_name: table.to_string(),
            schema_name: schema.to_string(),
            row_count: 0,
            dead_tuples: 0,
            table_size_bytes: 0,
            index_size_bytes: 0,
            toast_size_bytes: 0,
            columns: vec![],
            last_analyze: None,
            last_autoanalyze: None,
            analyze_count: 0,
        });

        table_stats.row_count = row_count;
        table_stats.last_analyze = Some(now);
        table_stats.analyze_count += 1;

        AnalyzeResult {
            table: key,
            row_count,
            pages_analyzed: row_count / 100 + 1,
            sample_size: sample_size as u64,
            duration_ms: 50,
            columns_analyzed: table_stats.columns.len() as u32,
        }
    }

    /// Analyze a table using real data from a `MiracleEngine`
    pub async fn analyze_with_engine(
        &self,
        schema: &str,
        table: &str,
        options: &AnalyzeOptions,
        engine: &crate::engine::MiracleEngine,
    ) -> Result<AnalyzeResult, String> {
        let start = std::time::Instant::now();
        let now = chrono::Utc::now().timestamp();
        let key = format!("{}.{}", schema, table);
        let escaped = table.replace('"', "\"\"");

        let arrow_schema = engine
            .get_table_schema(table)
            .await
            .ok_or_else(|| format!("Table '{}' not found", table))?;

        let (row_count, batches) = if let Some(limit) = options.sample_size {
            let count_sql = format!("SELECT COUNT(*) FROM \"{}\"", escaped);
            let count_batches = engine
                .query(&count_sql)
                .await
                .map_err(|e| e.to_string())?
                .collect()
                .await
                .map_err(|e| e.to_string())?;
            let exact_count = count_batches
                .first()
                .filter(|b| b.num_rows() > 0 && b.num_columns() > 0)
                .and_then(|b| {
                    let col = b.column(0);
                    if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                        Some(arr.value(0).max(0) as u64)
                    } else {
                        col.as_any()
                            .downcast_ref::<UInt64Array>()
                            .map(|arr| arr.value(0))
                    }
                })
                .unwrap_or(0);

            let sample_sql = format!("SELECT * FROM \"{}\" LIMIT {}", escaped, limit);
            let sample_batches = engine
                .query(&sample_sql)
                .await
                .map_err(|e| e.to_string())?
                .collect()
                .await
                .map_err(|e| e.to_string())?;
            (exact_count, sample_batches)
        } else {
            let sql = format!("SELECT * FROM \"{}\"", escaped);
            let all_batches = engine
                .query(&sql)
                .await
                .map_err(|e| e.to_string())?
                .collect()
                .await
                .map_err(|e| e.to_string())?;
            let exact_count = all_batches.iter().map(|b| b.num_rows() as u64).sum();
            (exact_count, all_batches)
        };

        let sample_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let sampled_bytes: u64 = batches
            .iter()
            .map(|b| b.get_array_memory_size() as u64)
            .sum();
        let table_size_bytes = if sample_rows > 0 && row_count > sample_rows {
            ((sampled_bytes as f64 / sample_rows as f64) * row_count as f64) as u64
        } else {
            sampled_bytes
        };

        let target_columns: Vec<(usize, String)> = arrow_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| match &options.columns {
                Some(cols) => cols.iter().any(|c| c == field.name()),
                None => true,
            })
            .map(|(idx, field)| (idx, field.name().clone()))
            .collect();

        let mut computed_columns = Vec::with_capacity(target_columns.len());
        for (col_idx, col_name) in target_columns {
            let mut null_count: u64 = 0;
            let mut non_null_count: u64 = 0;
            let mut total_width: u64 = 0;
            let mut distinct: HashSet<String> = HashSet::new();
            let mut freq: HashMap<String, u64> = HashMap::new();

            for batch in &batches {
                let col = batch.column(col_idx);
                for row_idx in 0..batch.num_rows() {
                    if col.is_null(row_idx) {
                        null_count += 1;
                    } else {
                        let val = arrow::util::display::array_value_to_string(col, row_idx)
                            .unwrap_or_default();
                        non_null_count += 1;
                        total_width += val.len() as u64;
                        distinct.insert(val.clone());
                        *freq.entry(val).or_insert(0) += 1;
                    }
                }
            }

            let null_fraction = if sample_rows > 0 {
                null_count as f64 / sample_rows as f64
            } else {
                0.0
            };
            let n_distinct = distinct.len() as f64;
            let avg_width = if non_null_count > 0 {
                (total_width / non_null_count) as u32
            } else {
                0
            };

            let mut freq_entries: Vec<(String, u64)> = freq.into_iter().collect();
            freq_entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            freq_entries.truncate(5);

            let mut most_common_vals = Vec::with_capacity(freq_entries.len());
            let mut most_common_freqs = Vec::with_capacity(freq_entries.len());
            for (val, count) in freq_entries {
                most_common_vals.push(serde_json::Value::String(val));
                most_common_freqs.push(if sample_rows > 0 {
                    count as f64 / sample_rows as f64
                } else {
                    0.0
                });
            }

            computed_columns.push(ColumnStats {
                column_name: col_name,
                null_fraction,
                n_distinct,
                avg_width,
                most_common_vals,
                most_common_freqs,
                histogram_bounds: Vec::new(),
                correlation: 0.0,
            });
        }

        let columns_analyzed = computed_columns.len() as u32;
        let mut stats = self.stats.write().await;
        let table_stats = stats.entry(key.clone()).or_insert_with(|| TableStats {
            table_name: table.to_string(),
            schema_name: schema.to_string(),
            row_count: 0,
            dead_tuples: 0,
            table_size_bytes: 0,
            index_size_bytes: 0,
            toast_size_bytes: 0,
            columns: Vec::new(),
            last_analyze: None,
            last_autoanalyze: None,
            analyze_count: 0,
        });

        table_stats.row_count = row_count;
        table_stats.table_size_bytes = table_size_bytes;
        if options.columns.is_some() {
            for col_stat in computed_columns {
                if let Some(existing) = table_stats
                    .columns
                    .iter_mut()
                    .find(|c| c.column_name == col_stat.column_name)
                {
                    *existing = col_stat;
                } else {
                    table_stats.columns.push(col_stat);
                }
            }
        } else {
            table_stats.columns = computed_columns;
        }
        table_stats.last_analyze = Some(now);
        table_stats.analyze_count += 1;

        let duration_ms = start.elapsed().as_millis() as u64;

        Ok(AnalyzeResult {
            table: key,
            row_count,
            pages_analyzed: row_count / 100 + 1,
            sample_size: sample_rows,
            duration_ms,
            columns_analyzed,
        })
    }

    /// Update column statistics
    pub async fn update_column_stats(&self, schema: &str, table: &str, column_stats: ColumnStats) {
        let key = format!("{}.{}", schema, table);
        let mut stats = self.stats.write().await;

        if let Some(table_stats) = stats.get_mut(&key) {
            if let Some(col) = table_stats
                .columns
                .iter_mut()
                .find(|c| c.column_name == column_stats.column_name)
            {
                *col = column_stats;
            } else {
                table_stats.columns.push(column_stats);
            }
        }
    }

    /// Get table statistics
    pub async fn get_stats(&self, schema: &str, table: &str) -> Option<TableStats> {
        let key = format!("{}.{}", schema, table);
        let stats = self.stats.read().await;
        stats.get(&key).cloned()
    }

    /// Get column statistics
    pub async fn get_column_stats(
        &self,
        schema: &str,
        table: &str,
        column: &str,
    ) -> Option<ColumnStats> {
        let key = format!("{}.{}", schema, table);
        let stats = self.stats.read().await;
        stats
            .get(&key)?
            .columns
            .iter()
            .find(|c| c.column_name == column)
            .cloned()
    }

    /// Estimate selectivity for equality
    pub async fn estimate_eq_selectivity(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        value: &serde_json::Value,
    ) -> f64 {
        if let Some(col_stats) = self.get_column_stats(schema, table, column).await {
            // Check most common values
            for (i, mcv) in col_stats.most_common_vals.iter().enumerate() {
                if mcv == value {
                    return col_stats.most_common_freqs.get(i).copied().unwrap_or(0.1);
                }
            }

            // Not in MCV, estimate from n_distinct
            if col_stats.n_distinct > 0.0 {
                return 1.0 / col_stats.n_distinct;
            }
        }

        0.1 // Default selectivity
    }

    /// Estimate selectivity for range
    pub async fn estimate_range_selectivity(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        low: Option<&serde_json::Value>,
        high: Option<&serde_json::Value>,
    ) -> f64 {
        if let Some(col_stats) = self.get_column_stats(schema, table, column).await {
            if !col_stats.histogram_bounds.is_empty() {
                let buckets = col_stats.histogram_bounds.len() - 1;
                // Simplified histogram lookup
                return buckets as f64 / 10.0 / col_stats.histogram_bounds.len() as f64;
            }
        }

        0.33 // Default range selectivity
    }

    /// List all statistics
    pub async fn list_all(&self) -> Vec<TableStats> {
        let stats = self.stats.read().await;
        stats.values().cloned().collect()
    }

    /// Clear statistics
    pub async fn clear(&self, schema: &str, table: &str) {
        let key = format!("{}.{}", schema, table);
        let mut stats = self.stats.write().await;
        stats.remove(&key);
    }
}

impl Default for StatisticsCollector {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use std::sync::Arc;

    #[tokio::test]
    async fn test_analyze_with_engine_computes_real_stats() {
        let engine = crate::engine::MiracleEngine::new().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("category", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("a"),
                    Some("a"),
                    Some("b"),
                    Some("b"),
                    None,
                ])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("events", Arc::new(table))
            .unwrap();

        let collector = StatisticsCollector::new();
        let result = collector
            .analyze_with_engine("public", "events", &AnalyzeOptions::default(), &engine)
            .await
            .unwrap();

        assert_eq!(result.table, "public.events");
        assert_eq!(result.row_count, 6);
        assert_eq!(result.sample_size, 6);
        assert_eq!(result.columns_analyzed, 2);

        let cat_stats = collector
            .get_column_stats("public", "events", "category")
            .await
            .unwrap();
        assert!((cat_stats.null_fraction - (1.0 / 6.0)).abs() < 1e-9);
        assert_eq!(cat_stats.n_distinct, 2.0);
        assert_eq!(cat_stats.avg_width, 1);
        assert_eq!(cat_stats.most_common_vals[0], serde_json::json!("a"));
        assert_eq!(cat_stats.most_common_vals[1], serde_json::json!("b"));
        assert!((cat_stats.most_common_freqs[0] - (3.0 / 6.0)).abs() < 1e-9);
        assert!((cat_stats.most_common_freqs[1] - (2.0 / 6.0)).abs() < 1e-9);

        let id_stats = collector
            .get_column_stats("public", "events", "id")
            .await
            .unwrap();
        assert_eq!(id_stats.null_fraction, 0.0);
        assert_eq!(id_stats.n_distinct, 6.0);

        let table_stats = collector.get_stats("public", "events").await.unwrap();
        assert_eq!(table_stats.row_count, 6);
        assert_eq!(table_stats.analyze_count, 1);
        assert!(table_stats.table_size_bytes > 0);
    }
}
