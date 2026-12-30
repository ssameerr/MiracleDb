use arrow::array::{
    Array, FixedSizeListArray, Float32Array, Int32Array, Int64Array, LargeStringArray, RecordBatch,
    StringArray, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema};
use futures::stream::TryStreamExt;
use lance::dataset::{Dataset, WriteParams};
use lance::index::vector::VectorIndexParams;
use lance_index::{DatasetIndexExt, IndexType};
use lance_linalg::distance::MetricType;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub mod embeddings;
pub mod quantization;

/// Configuration for vector index creation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VectorIndexConfig {
    /// Distance metric (L2, Cosine, Dot)
    pub metric_type: String,
    /// Number of partitions for IVF index
    pub num_partitions: Option<usize>,
    /// Number of sub-vectors for PQ
    pub num_sub_vectors: Option<usize>,
    /// Max iterations for training
    pub max_iters: Option<usize>,
}

impl Default for VectorIndexConfig {
    fn default() -> Self {
        Self {
            metric_type: "L2".to_string(),
            num_partitions: Some(256),
            num_sub_vectors: Some(16),
            max_iters: Some(50),
        }
    }
}

pub struct VectorIndexManager {
    base_path: String,
}

impl VectorIndexManager {
    pub fn new(base_path: &str) -> Self {
        Self {
            base_path: base_path.to_string(),
        }
    }

    /// Create a vector index on a column in a Lance dataset
    pub async fn create_index(
        &self,
        table_name: &str,
        column: &str,
        config: VectorIndexConfig,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let uri = format!("{}/{}", self.base_path, table_name);

        tracing::info!(
            "Creating vector index on {}.{} at {}",
            table_name,
            column,
            uri
        );

        // Open the Lance dataset
        let mut dataset = Dataset::open(&uri)
            .await
            .map_err(|e| format!("Failed to open Lance dataset at {}: {}", uri, e))?;

        // Parse metric type
        let metric = match config.metric_type.to_uppercase().as_str() {
            "L2" => MetricType::L2,
            "COSINE" => MetricType::Cosine,
            "DOT" => MetricType::Dot,
            _ => {
                tracing::warn!(
                    "Unknown metric type {}, defaulting to L2",
                    config.metric_type
                );
                MetricType::L2
            }
        };

        // IVF-PQ training requires at least num_sub_vectors * 16 rows.
        // For tiny datasets, skip physical index creation (sequential scan is fast enough).
        let row_count = dataset.count_rows(None).await.unwrap_or(0);
        let num_sub_vectors = config.num_sub_vectors.unwrap_or(16);
        let min_rows_for_pq = num_sub_vectors * 16;

        if row_count < min_rows_for_pq {
            tracing::info!(
                "Dataset {}.{} has {} rows (< {} required for IVF-PQ); skipping physical index build",
                table_name, column, row_count, min_rows_for_pq
            );
            return Ok(());
        }

        let requested_partitions = config.num_partitions.unwrap_or(256);
        let max_iters = config.max_iters.unwrap_or(50);
        // Cap partitions to half the row count so k-means training has enough data
        let num_partitions = (requested_partitions).min(row_count / 2).max(1);

        let params = VectorIndexParams::ivf_pq(
            num_partitions,
            8, // num_bits for PQ (8-bit quantization)
            num_sub_vectors,
            metric,
            max_iters,
        );

        // Create the vector index (Lance 0.19: IndexType::Vector = legacy IvfPq alias)
        dataset
            .create_index(&[column], IndexType::Vector, None, &params, true)
            .await
            .map_err(|e| {
                format!(
                    "Failed to create vector index on {}.{}: {}",
                    table_name, column, e
                )
            })?;

        tracing::info!(
            "Successfully created IVF-PQ vector index on {}.{} (metric: {:?}, partitions: {})",
            table_name,
            column,
            metric,
            num_partitions
        );

        Ok(())
    }

    /// Search for k nearest neighbors
    pub async fn search(
        &self,
        table_name: &str,
        column: &str,
        vector: &[f32],
        k: usize,
        threshold: Option<f32>,
    ) -> Result<Vec<VectorSearchResult>, Box<dyn std::error::Error>> {
        let uri = format!("{}/{}", self.base_path, table_name);

        tracing::debug!(
            "Vector search on {}.{}: k={}, vector_len={}, threshold={:?}",
            table_name,
            column,
            k,
            vector.len(),
            threshold
        );

        // Open the Lance dataset
        let dataset = Dataset::open(&uri)
            .await
            .map_err(|e| format!("Failed to open Lance dataset at {}: {}", uri, e))?;

        // Convert vector to Float32Array
        let vector_array = Float32Array::from(vector.to_vec());

        // Create a scanner with vector search
        let mut scanner = dataset.scan();
        scanner.nearest(column, &vector_array, k)?;

        // Add distance threshold filter if specified
        if let Some(_thresh) = threshold {
            // Note: Lance returns results sorted by distance, so we filter after
            scanner.limit(Some(k as i64), None)?;
        }

        // Execute the query and collect results
        let batches = scanner
            .try_into_stream()
            .await?
            .try_collect::<Vec<RecordBatch>>()
            .await?;

        let mut results = Vec::new();

        for batch in batches {
            let schema = batch.schema();

            // Find the ID column (assume it's named "id")
            let id_col_idx = schema
                .fields()
                .iter()
                .position(|f| f.name() == "id")
                .ok_or("No 'id' column found in Lance dataset")?;

            // Find the distance column (Lance adds "_distance" column)
            let distance_col_name = format!("{}_distance", column);
            let distance_col_idx = schema
                .fields()
                .iter()
                .position(|f| f.name() == &distance_col_name);

            // Extract results from batch
            for row_idx in 0..batch.num_rows() {
                let id_array = batch.column(id_col_idx);
                let id = match id_array.data_type() {
                    DataType::Utf8 => {
                        let string_array = id_array
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or("Failed to cast id column to StringArray")?;
                        string_array.value(row_idx).to_string()
                    }
                    DataType::Int32 | DataType::Int64 => {
                        format!("{:?}", id_array.slice(row_idx, 1))
                    }
                    _ => {
                        format!("{:?}", id_array.slice(row_idx, 1))
                    }
                };

                // Get distance if available
                let distance = if let Some(dist_idx) = distance_col_idx {
                    let dist_array = batch.column(dist_idx);
                    if let Some(float_array) = dist_array.as_any().downcast_ref::<Float32Array>() {
                        Some(float_array.value(row_idx))
                    } else {
                        None
                    }
                } else {
                    None
                };

                // Apply threshold filter if specified
                if let (Some(thresh), Some(dist)) = (threshold, distance) {
                    if dist > thresh {
                        continue;
                    }
                }

                results.push(VectorSearchResult {
                    id,
                    distance,
                    score: distance.map(|d| 1.0 / (1.0 + d)), // Convert distance to similarity score
                });
            }
        }

        tracing::debug!("Vector search returned {} results", results.len());

        Ok(results)
    }

    /// Check if a dataset exists
    pub async fn dataset_exists(&self, table_name: &str) -> bool {
        let uri = format!("{}/{}", self.base_path, table_name);
        Dataset::open(&uri).await.is_ok()
    }

    /// Get dataset statistics
    pub async fn get_stats(
        &self,
        table_name: &str,
    ) -> Result<DatasetStats, Box<dyn std::error::Error>> {
        let uri = format!("{}/{}", self.base_path, table_name);
        let dataset = Dataset::open(&uri).await?;

        let count = dataset.count_rows(None).await?;
        let version = dataset.version().version;

        Ok(DatasetStats {
            row_count: count,
            version,
        })
    }

    /// Harvest a bounded sample of rows and vectors from Lance datasets under `base_path`
    /// for projection into the in-memory `KnowledgeGraph`.
    pub async fn snapshot_embeddings(
        &self,
        limit_per_table: usize,
    ) -> Vec<crate::knowledge::EmbeddingSnapshot> {
        if limit_per_table == 0 {
            return Vec::new();
        }
        let Ok(read_dir) = std::fs::read_dir(&self.base_path) else {
            return Vec::new();
        };

        let mut entries: Vec<(String, String)> = Vec::new();
        for entry in read_dir.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let raw_name = entry.file_name().to_string_lossy().to_string();
            if raw_name.starts_with('.') {
                continue;
            }
            let table_name = raw_name
                .strip_suffix(".lance")
                .unwrap_or(&raw_name)
                .to_string();
            let uri = path.to_string_lossy().to_string();
            entries.push((table_name, uri));
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

        let mut snapshots = Vec::new();

        for (table_name, uri) in entries {
            let Ok(dataset) = Dataset::open(&uri).await else {
                continue;
            };

            let mut scanner = dataset.scan();
            if scanner.limit(Some(limit_per_table as i64), None).is_err() {
                continue;
            }
            let Ok(stream) = scanner.try_into_stream().await else {
                continue;
            };
            let Ok(batches) = stream.try_collect::<Vec<RecordBatch>>().await else {
                continue;
            };

            let mut table_rows = 0usize;
            for batch in batches {
                let schema = batch.schema();
                let id_col_idx = schema
                    .fields()
                    .iter()
                    .position(|f| f.name() == "id");
                let vector_col_idx = schema.fields().iter().position(|f| {
                    matches!(
                        f.data_type(),
                        DataType::FixedSizeList(inner, _)
                            if matches!(inner.data_type(), DataType::Float32)
                    )
                });

                for row_idx in 0..batch.num_rows() {
                    if table_rows >= limit_per_table {
                        break;
                    }
                    let row_id = extract_row_id(&batch, id_col_idx, row_idx, table_rows);

                    let mut text_parts = vec![table_name.clone()];
                    for col in batch.columns() {
                        if col.is_null(row_idx) {
                            continue;
                        }
                        match col.data_type() {
                            DataType::Utf8 => {
                                if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
                                    let s = arr.value(row_idx).trim();
                                    if !s.is_empty() {
                                        text_parts.push(s.to_string());
                                    }
                                }
                            }
                            DataType::LargeUtf8 => {
                                if let Some(arr) = col.as_any().downcast_ref::<LargeStringArray>() {
                                    let s = arr.value(row_idx).trim();
                                    if !s.is_empty() {
                                        text_parts.push(s.to_string());
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    let text = text_parts.join(" ");

                    let vector = vector_col_idx.and_then(|col_idx| {
                        let col = batch.column(col_idx);
                        if col.is_null(row_idx) {
                            return None;
                        }
                        let fsl = col.as_any().downcast_ref::<FixedSizeListArray>()?;
                        let values = fsl.value(row_idx);
                        let float_arr = values.as_any().downcast_ref::<Float32Array>()?;
                        let vec: Vec<f32> = (0..float_arr.len())
                            .map(|i| {
                                if float_arr.is_null(i) {
                                    0.0
                                } else {
                                    float_arr.value(i)
                                }
                            })
                            .collect();
                        if vec.is_empty() {
                            None
                        } else {
                            Some(vec)
                        }
                    });

                    let model_id = if vector.is_some() {
                        Some("lance".to_string())
                    } else {
                        None
                    };

                    snapshots.push(crate::knowledge::EmbeddingSnapshot {
                        id: format!("lance:{table_name}:{row_id}"),
                        text,
                        vector,
                        model_id,
                    });
                    table_rows += 1;
                }
                if table_rows >= limit_per_table {
                    break;
                }
            }
        }

        snapshots
    }
}

fn extract_row_id(
    batch: &RecordBatch,
    id_col_idx: Option<usize>,
    row_idx: usize,
    fallback_idx: usize,
) -> String {
    if let Some(col_idx) = id_col_idx {
        let col = batch.column(col_idx);
        if !col.is_null(row_idx) {
            match col.data_type() {
                DataType::Utf8 => {
                    if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
                        let value = arr.value(row_idx);
                        if !value.is_empty() {
                            return value.to_string();
                        }
                    }
                }
                DataType::LargeUtf8 => {
                    if let Some(arr) = col.as_any().downcast_ref::<LargeStringArray>() {
                        let value = arr.value(row_idx);
                        if !value.is_empty() {
                            return value.to_string();
                        }
                    }
                }
                DataType::Int32 => {
                    if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
                        return arr.value(row_idx).to_string();
                    }
                }
                DataType::Int64 => {
                    if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                        return arr.value(row_idx).to_string();
                    }
                }
                DataType::UInt64 => {
                    if let Some(arr) = col.as_any().downcast_ref::<UInt64Array>() {
                        return arr.value(row_idx).to_string();
                    }
                }
                _ => {}
            }
        }
    }
    format!("row-{fallback_idx}")
}

/// Result from vector search
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VectorSearchResult {
    pub id: String,
    pub distance: Option<f32>,
    pub score: Option<f32>,
}

/// Dataset statistics
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DatasetStats {
    pub row_count: usize,
    pub version: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::record_batch::RecordBatchIterator;
    use tempfile::TempDir;

    #[tokio::test]
    async fn snapshot_embeddings_reads_lance_and_skips_non_lance() {
        let missing = VectorIndexManager::new("/nonexistent/miracledb-lance-path");
        assert!(missing.snapshot_embeddings(10).await.is_empty());

        let temp_dir = TempDir::new().unwrap();
        let base_path = temp_dir.path().to_str().unwrap();

        // Create a non-Lance directory that should be skipped quietly.
        std::fs::create_dir(temp_dir.path().join("not_a_dataset")).unwrap();

        // Create a Lance dataset with id, title, and FixedSizeList<Float32> embedding.
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("title", DataType::Utf8, true),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 3),
                true,
            ),
        ]));
        let ids = Int64Array::from(vec![10, 20, 30]);
        let titles = StringArray::from(vec![Some("alpha note"), Some("beta note"), Some("gamma")]);
        let vec_values = Arc::new(Float32Array::from(vec![
            1.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 1.0,
        ]));
        let vec_field = Arc::new(Field::new("item", DataType::Float32, true));
        let vec_col = FixedSizeListArray::try_new(vec_field, 3, vec_values, None).unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(ids), Arc::new(titles), Arc::new(vec_col)],
        )
        .unwrap();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        let uri = format!("{}/orders", base_path);
        Dataset::write(
            reader,
            &uri,
            Some(WriteParams {
                mode: lance::dataset::WriteMode::Create,
                ..Default::default()
            }),
        )
        .await
        .unwrap();

        // Create a Lance dataset without a vector column to verify model_id: None fallback.
        let text_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("body", DataType::Utf8, true),
        ]));
        let text_batch = RecordBatch::try_new(
            text_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["doc-1"])),
                Arc::new(StringArray::from(vec![Some("plain text row")])),
            ],
        )
        .unwrap();
        let text_reader = RecordBatchIterator::new(vec![Ok(text_batch)].into_iter(), text_schema);
        Dataset::write(
            text_reader,
            &format!("{}/notes", base_path),
            Some(WriteParams {
                mode: lance::dataset::WriteMode::Create,
                ..Default::default()
            }),
        )
        .await
        .unwrap();

        let mgr = VectorIndexManager::new(base_path);
        assert!(mgr.snapshot_embeddings(0).await.is_empty());

        let snaps = mgr.snapshot_embeddings(2).await;
        assert_eq!(snaps.len(), 3);

        let note = snaps
            .iter()
            .find(|s| s.id == "lance:notes:doc-1")
            .expect("notes snapshot missing");
        assert!(note.text.contains("notes"));
        assert!(note.text.contains("plain text row"));
        assert!(note.vector.is_none());
        assert_eq!(note.model_id, None);

        let order = snaps
            .iter()
            .find(|s| s.id == "lance:orders:10")
            .expect("orders:10 snapshot missing");
        assert!(order.text.contains("orders"));
        assert!(order.text.contains("alpha note"));
        assert_eq!(order.vector.as_deref(), Some(&[1.0, 0.0, 0.0][..]));
        assert_eq!(order.model_id.as_deref(), Some("lance"));
    }
}
