//! 50-table INNER JOIN stress test (Section 49).
//!
//! Runs on a 16 MiB thread stack because DataFusion 41's recursive logical/physical
//! optimizer passes over a 50-deep left-deep join tree exceed Tokio's default 2 MiB
//! worker stack in debug builds.

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use miracledb::engine::{EngineConfig, MiracleEngine};
use tempfile::tempdir;

const TABLE_COUNT: usize = 50;
const ROWS_PER_TABLE: usize = 10;

#[test]
fn test_fifty_table_inner_join_stress() {
    let handle = std::thread::Builder::new()
        .name("fifty-join-stress".to_string())
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(run_fifty_join_stress());
        })
        .unwrap();
    handle.join().unwrap();
}

async fn run_fifty_join_stress() {
    let dir = tempdir().unwrap();
    let cfg = EngineConfig {
        data_dir: dir.path().to_string_lossy().to_string(),
        ..Default::default()
    };
    let engine = MiracleEngine::with_config(cfg).await.unwrap();

    for t in 0..TABLE_COUNT {
        let val_col = format!("v{t}");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(&val_col, DataType::Utf8, false),
        ]));
        let ids: Vec<i64> = (0..ROWS_PER_TABLE as i64).collect();
        let vals: Vec<String> = (0..ROWS_PER_TABLE).map(|r| format!("t{t}_r{r}")).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(vals)),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table(format!("join_t{t}"), Arc::new(table))
            .unwrap();
    }

    let mut sql = String::from(
        "SELECT COUNT(*) AS matched, MIN(join_t0.id) AS min_id, MAX(join_t49.id) AS max_id FROM join_t0",
    );
    for t in 1..TABLE_COUNT {
        sql.push_str(&format!(
            " INNER JOIN join_t{t} ON join_t0.id = join_t{t}.id"
        ));
    }

    let batches = engine.query(&sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);

    let matched = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    let min_id = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    let max_id = batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);

    assert_eq!(matched, ROWS_PER_TABLE as i64);
    assert_eq!(min_id, 0);
    assert_eq!(max_id, (ROWS_PER_TABLE - 1) as i64);
}
