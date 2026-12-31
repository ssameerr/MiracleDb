//! 1,000,000-row vectorized aggregation validation/benchmark test (Section 49).

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{Float64Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use miracledb::engine::{EngineConfig, MiracleEngine};
use tempfile::tempdir;

const NUM_BATCHES: usize = 10;
const ROWS_PER_BATCH: usize = 100_000;
const TOTAL_ROWS: usize = NUM_BATCHES * ROWS_PER_BATCH; // 1,000,000

#[tokio::test]
async fn test_one_million_rows_aggregation() {
    let dir = tempdir().unwrap();
    let cfg = EngineConfig {
        data_dir: dir.path().to_string_lossy().to_string(),
        ..Default::default()
    };
    let engine = MiracleEngine::with_config(cfg).await.unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("bucket", DataType::Int64, false),
        Field::new("amount", DataType::Float64, false),
    ]));

    let mut batches = Vec::with_capacity(NUM_BATCHES);
    for b in 0..NUM_BATCHES {
        let base = (b * ROWS_PER_BATCH) as i64;
        let ids: Vec<i64> = (base..base + ROWS_PER_BATCH as i64).collect();
        let buckets: Vec<i64> = ids.iter().map(|i| i % 10).collect();
        let amounts: Vec<f64> = ids.iter().map(|i| (i % 100) as f64).collect();
        batches.push(
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(buckets)),
                    Arc::new(Float64Array::from(amounts)),
                ],
            )
            .unwrap(),
        );
    }

    let table = MemTable::try_new(schema, vec![batches]).unwrap();
    engine
        .ctx
        .register_table("events_1m", Arc::new(table))
        .unwrap();

    let start = Instant::now();
    let res = engine
        .query("SELECT COUNT(*) AS cnt, SUM(amount) AS total FROM events_1m")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let agg_ms = start.elapsed().as_millis();

    let cnt = res[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    let total = res[0]
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .value(0);

    // Sum of 0..99 is 4950; repeated 10,000 times across 1,000,000 rows = 49,500,000.0
    assert_eq!(cnt, TOTAL_ROWS as i64);
    assert!((total - 49_500_000.0).abs() < 1e-3, "got total={total}");

    let grp_start = Instant::now();
    let grp = engine
        .query("SELECT bucket, COUNT(*) AS cnt FROM events_1m GROUP BY bucket ORDER BY bucket")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let grp_ms = grp_start.elapsed().as_millis();

    let total_grouped_rows: usize = grp.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_grouped_rows, 10);
    for batch in &grp {
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..counts.len() {
            assert_eq!(counts.value(i), (TOTAL_ROWS / 10) as i64);
        }
    }

    println!(
        "1M rows aggregation: {} ms, 10-bucket GROUP BY: {} ms",
        agg_ms, grp_ms
    );
}
