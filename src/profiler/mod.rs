//! Profiler Module - Query and system profiling

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

/// Query profile
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryProfile {
    pub query_id: String,
    pub sql: String,
    pub start_time: i64,
    pub end_time: Option<i64>,
    pub duration_ms: Option<u64>,
    pub rows_scanned: u64,
    pub rows_returned: u64,
    pub bytes_processed: u64,
    pub stages: Vec<StageProfile>,
}

/// Execution stage profile
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StageProfile {
    pub name: String,
    pub start_ms: u64,
    pub duration_ms: u64,
    pub rows_in: u64,
    pub rows_out: u64,
    pub memory_bytes: u64,
}

/// Explain plan node
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExplainNode {
    pub node_type: String,
    pub description: String,
    pub estimated_rows: u64,
    pub estimated_cost: f64,
    pub children: Vec<ExplainNode>,
}

/// Active query info
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ActiveQuery {
    pub query_id: String,
    pub sql: String,
    pub user_id: String,
    pub started_at: i64,
    pub state: QueryState,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum QueryState {
    Parsing,
    Planning,
    Executing,
    Fetching,
    Complete,
    Failed,
}

/// Query profiler
pub struct Profiler {
    profiles: RwLock<HashMap<String, QueryProfile>>,
    active_queries: RwLock<HashMap<String, ActiveQuery>>,
    max_history: usize,
}

impl Profiler {
    pub fn new(max_history: usize) -> Self {
        Self {
            profiles: RwLock::new(HashMap::new()),
            active_queries: RwLock::new(HashMap::new()),
            max_history,
        }
    }

    /// Start profiling a query
    pub async fn start_query(&self, query_id: &str, sql: &str, user_id: &str) {
        let profile = QueryProfile {
            query_id: query_id.to_string(),
            sql: sql.to_string(),
            start_time: chrono::Utc::now().timestamp_millis(),
            end_time: None,
            duration_ms: None,
            rows_scanned: 0,
            rows_returned: 0,
            bytes_processed: 0,
            stages: vec![],
        };

        let active = ActiveQuery {
            query_id: query_id.to_string(),
            sql: sql.to_string(),
            user_id: user_id.to_string(),
            started_at: chrono::Utc::now().timestamp(),
            state: QueryState::Parsing,
        };

        let mut profiles = self.profiles.write().await;
        let mut active_queries = self.active_queries.write().await;

        profiles.insert(query_id.to_string(), profile);
        active_queries.insert(query_id.to_string(), active);
    }

    /// Update query state
    pub async fn update_state(&self, query_id: &str, state: QueryState) {
        let mut active_queries = self.active_queries.write().await;
        if let Some(query) = active_queries.get_mut(query_id) {
            query.state = state;
        }
    }

    /// Add stage to profile
    pub async fn add_stage(&self, query_id: &str, stage: StageProfile) {
        let mut profiles = self.profiles.write().await;
        if let Some(profile) = profiles.get_mut(query_id) {
            profile.stages.push(stage);
        }
    }

    /// Complete query profiling
    pub async fn complete_query(&self, query_id: &str, rows_returned: u64) {
        let end_time = chrono::Utc::now().timestamp_millis();

        let mut profiles = self.profiles.write().await;
        if let Some(profile) = profiles.get_mut(query_id) {
            profile.end_time = Some(end_time);
            profile.duration_ms = Some((end_time - profile.start_time) as u64);
            profile.rows_returned = rows_returned;
        }

        let mut active_queries = self.active_queries.write().await;
        active_queries.remove(query_id);

        // Trim old profiles
        if profiles.len() > self.max_history {
            let oldest = profiles
                .values()
                .min_by_key(|p| p.start_time)
                .map(|p| p.query_id.clone());
            if let Some(id) = oldest {
                profiles.remove(&id);
            }
        }
    }

    /// Get query profile
    pub async fn get_profile(&self, query_id: &str) -> Option<QueryProfile> {
        let profiles = self.profiles.read().await;
        profiles.get(query_id).cloned()
    }

    /// Get all active queries
    pub async fn get_active_queries(&self) -> Vec<ActiveQuery> {
        let active = self.active_queries.read().await;
        active.values().cloned().collect()
    }

    /// Get slow queries
    pub async fn get_slow_queries(&self, threshold_ms: u64) -> Vec<QueryProfile> {
        let profiles = self.profiles.read().await;
        profiles
            .values()
            .filter(|p| p.duration_ms.unwrap_or(0) >= threshold_ms)
            .cloned()
            .collect()
    }

    /// Generate EXPLAIN plan
    pub fn explain(&self, sql: &str) -> ExplainNode {
        // In production: would parse SQL and generate actual plan
        let sql_lower = sql.to_lowercase();

        let mut root = ExplainNode {
            node_type: "Query".to_string(),
            description: "Query Plan".to_string(),
            estimated_rows: 1000,
            estimated_cost: 100.0,
            children: vec![],
        };

        if sql_lower.contains("join") {
            root.children.push(ExplainNode {
                node_type: "HashJoin".to_string(),
                description: "Hash join on key".to_string(),
                estimated_rows: 500,
                estimated_cost: 50.0,
                children: vec![
                    ExplainNode {
                        node_type: "SeqScan".to_string(),
                        description: "Sequential scan".to_string(),
                        estimated_rows: 1000,
                        estimated_cost: 20.0,
                        children: vec![],
                    },
                    ExplainNode {
                        node_type: "IndexScan".to_string(),
                        description: "Index scan".to_string(),
                        estimated_rows: 500,
                        estimated_cost: 10.0,
                        children: vec![],
                    },
                ],
            });
        } else if sql_lower.contains("where") {
            root.children.push(ExplainNode {
                node_type: "Filter".to_string(),
                description: "Filter with predicate".to_string(),
                estimated_rows: 100,
                estimated_cost: 15.0,
                children: vec![ExplainNode {
                    node_type: "SeqScan".to_string(),
                    description: "Sequential scan".to_string(),
                    estimated_rows: 1000,
                    estimated_cost: 10.0,
                    children: vec![],
                }],
            });
        } else {
            root.children.push(ExplainNode {
                node_type: "SeqScan".to_string(),
                description: "Sequential scan".to_string(),
                estimated_rows: 1000,
                estimated_cost: 10.0,
                children: vec![],
            });
        }

        root
    }

    /// Generate a real EXPLAIN plan by executing `EXPLAIN <sql>` via DataFusion
    pub async fn explain_with_engine(
        &self,
        sql: &str,
        engine: &crate::engine::MiracleEngine,
    ) -> Result<ExplainNode, String> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            return Err("SQL query is empty".to_string());
        }

        let explain_sql = if trimmed
            .split_whitespace()
            .next()
            .map(|kw| kw.eq_ignore_ascii_case("EXPLAIN"))
            .unwrap_or(false)
        {
            trimmed.to_string()
        } else {
            format!("EXPLAIN {}", trimmed)
        };

        let batches = engine
            .query(&explain_sql)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;

        let mut physical_plan: Option<String> = None;
        let mut logical_plan: Option<String> = None;

        for batch in &batches {
            let schema = batch.schema();
            let type_idx = schema
                .index_of("plan_type")
                .ok()
                .or_else(|| (batch.num_columns() >= 2).then_some(0));
            let plan_idx = schema
                .index_of("plan")
                .ok()
                .or_else(|| (batch.num_columns() >= 2).then_some(1));

            let (Some(type_idx), Some(plan_idx)) = (type_idx, plan_idx) else {
                continue;
            };

            let type_col = batch.column(type_idx).as_ref();
            let plan_col = batch.column(plan_idx).as_ref();

            for row in 0..batch.num_rows() {
                let (Some(plan_type), Some(plan_text)) =
                    (string_value_at(type_col, row), string_value_at(plan_col, row))
                else {
                    continue;
                };
                if plan_text.trim().is_empty() {
                    continue;
                }
                match plan_type.trim() {
                    "physical_plan" => physical_plan = Some(plan_text.to_string()),
                    "logical_plan" => logical_plan = Some(plan_text.to_string()),
                    _ => {}
                }
            }
        }

        let plan_text = physical_plan
            .or(logical_plan)
            .ok_or_else(|| "EXPLAIN output did not contain physical_plan or logical_plan".to_string())?;

        parse_explain_plan(&plan_text)
    }

    /// Analyze query for optimization suggestions
    pub fn analyze(&self, sql: &str) -> Vec<String> {
        let sql_lower = sql.to_lowercase();
        let mut suggestions = Vec::new();

        if sql_lower.contains("select *") {
            suggestions
                .push("Consider selecting only needed columns instead of SELECT *".to_string());
        }

        if !sql_lower.contains("limit") && sql_lower.contains("select") {
            suggestions.push("Consider adding LIMIT to prevent fetching too many rows".to_string());
        }

        if sql_lower.contains("like '%") {
            suggestions.push("Leading wildcard in LIKE prevents index usage".to_string());
        }

        if sql_lower.contains("or") && sql_lower.contains("where") {
            suggestions.push("OR conditions may prevent index usage, consider UNION".to_string());
        }

        suggestions
    }
}

impl Default for Profiler {
    fn default() -> Self {
        Self::new(10000)
    }
}

fn string_value_at(col: &dyn arrow::array::Array, row: usize) -> Option<&str> {
    if col.is_null(row) {
        return None;
    }
    if let Some(arr) = col.as_any().downcast_ref::<arrow::array::StringArray>() {
        Some(arr.value(row))
    } else if let Some(arr) = col
        .as_any()
        .downcast_ref::<arrow::array::LargeStringArray>()
    {
        Some(arr.value(row))
    } else {
        None
    }
}

fn parse_explain_plan(plan_text: &str) -> Result<ExplainNode, String> {
    let mut stack: Vec<(usize, ExplainNode)> = Vec::new();

    for line in plan_text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        let (node_type, description) = match trimmed.split_once(':') {
            Some((ty, desc)) => (ty.trim().to_string(), desc.trim().to_string()),
            None => (trimmed.to_string(), trimmed.to_string()),
        };
        let node = ExplainNode {
            node_type,
            description,
            estimated_rows: 0,
            estimated_cost: 0.0,
            children: Vec::new(),
        };

        while let Some((top_indent, _)) = stack.last() {
            if *top_indent >= indent && stack.len() > 1 {
                let (_, finished) = stack.pop().unwrap();
                if let Some((_, parent)) = stack.last_mut() {
                    parent.children.push(finished);
                }
            } else {
                break;
            }
        }

        stack.push((indent, node));
    }

    if stack.is_empty() {
        return Err("EXPLAIN plan text was empty".to_string());
    }

    while stack.len() > 1 {
        let (_, finished) = stack.pop().unwrap();
        if let Some((_, parent)) = stack.last_mut() {
            parent.children.push(finished);
        }
    }

    Ok(stack.pop().unwrap().1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;

    fn collect_node_types(node: &ExplainNode, out: &mut Vec<String>) {
        out.push(node.node_type.clone());
        for child in &node.children {
            collect_node_types(child, out);
        }
    }

    #[test]
    fn test_parse_explain_plan_tree_structure() {
        let plan = "\
HashJoinExec: mode=Partitioned, join_type=Inner, on=[(id@0, id@0)]
  FilterExec: id@0 > 1
    MemoryExec: partitions=1, partition_sizes=[1]
  MemoryExec: partitions=1, partition_sizes=[2]";

        let root = parse_explain_plan(plan).unwrap();
        assert_eq!(root.node_type, "HashJoinExec");
        assert_eq!(root.children.len(), 2);
        assert_eq!(root.children[0].node_type, "FilterExec");
        assert_eq!(root.children[0].children.len(), 1);
        assert_eq!(root.children[0].children[0].node_type, "MemoryExec");
        assert_eq!(root.children[1].node_type, "MemoryExec");
    }

    #[tokio::test]
    async fn test_explain_with_engine_returns_real_datafusion_plan() {
        let engine = crate::engine::MiracleEngine::new().await.unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["alice", "bob", "carol"])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("users", Arc::new(table))
            .unwrap();

        let profiler = Profiler::new(100);
        let root = profiler
            .explain_with_engine("SELECT id, name FROM users WHERE id > 1", &engine)
            .await
            .unwrap();

        assert_ne!(root.node_type, "Query");
        assert_ne!(root.estimated_rows, 1000);
        assert!(!root.children.is_empty());

        let mut node_types = Vec::new();
        collect_node_types(&root, &mut node_types);
        assert!(
            node_types
                .iter()
                .any(|t| t.contains("MemoryExec") || t.contains("TableScan")),
            "expected scan node in plan, got: {:?}",
            node_types
        );
        assert!(
            node_types.iter().any(|t| t.contains("Filter")),
            "expected filter node in plan, got: {:?}",
            node_types
        );

        let err = profiler
            .explain_with_engine("SELECT * FROM nonexistent_table_xyz", &engine)
            .await;
        assert!(err.is_err());
    }
}
