//! Recursive Language Model (RLM) Agent
//!
//! Handles autonomous recursive task decomposition and execution using LLMs.

pub mod context;
pub mod tools;

use crate::api::why::WhyWalk;
use crate::engine::MiracleEngine;
use crate::graph::GraphDb;
use crate::nucleus::NucleusSystem;
use arrow::json::ArrayWriter;
use arrow::record_batch::RecordBatch;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub description: String,
    pub parent_id: Option<String>,
    pub status: TaskStatus,
    pub result: Option<String>,
    pub depth: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum TaskStatus {
    Pending,
    Running,
    Completed,
    Failed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Thought {
    pub task_id: String,
    pub content: String,
    pub reasoning: String,
    pub tools_called: Vec<String>,
}

pub struct RecursiveAgent {
    nucleus: Arc<NucleusSystem>,
    graph: Arc<GraphDb>,
    engine: RwLock<Option<Arc<MiracleEngine>>>,
    why: RwLock<Option<Arc<dyn WhyWalk>>>,
    context: RwLock<context::DynamicContext>,
}

impl RecursiveAgent {
    pub fn new(nucleus: Arc<NucleusSystem>, graph: Arc<GraphDb>) -> Self {
        Self {
            nucleus: nucleus.clone(),
            graph: graph.clone(),
            engine: RwLock::new(None),
            why: RwLock::new(None),
            context: RwLock::new(context::DynamicContext::new(nucleus, graph)),
        }
    }

    /// Attach a live SQL engine for real `sql_query` execution.
    pub async fn attach_engine(&self, engine: Arc<MiracleEngine>) {
        *self.engine.write().await = Some(engine);
    }

    /// Attach a live WhyWalk backend for `why_attention` and similarity search.
    pub async fn attach_why(&self, why: Arc<dyn WhyWalk>) {
        *self.why.write().await = Some(why);
    }

    /// Run the agent on a high-level goal
    pub async fn run(&self, goal: &str) -> String {
        let root_task = Task {
            id: uuid::Uuid::new_v4().to_string(),
            description: goal.to_string(),
            parent_id: None,
            status: TaskStatus::Pending,
            result: None,
            depth: 0,
        };

        self.execute_task(&root_task).await
    }

    /// Recursively execute a task
    #[async_recursion::async_recursion]
    async fn execute_task(&self, task: &Task) -> String {
        tracing::info!(
            task_id = %task.id,
            depth = task.depth,
            "RLM executing task: {}",
            task.description
        );

        // 1. Update Context (Peeking)
        {
            let mut ctx = self.context.write().await;
            ctx.add_observation(&format!("Started task: {}", task.description));
        }

        // 2. Think (keyword-driven routing over live capabilities)
        let thought = self.think(task).await;

        // 3. Decompose or Act
        if thought.tools_called.contains(&"recurse".to_string()) {
            // Decomposition path
            let sub_tasks = self.decompose(task).await;
            let mut results = Vec::new();

            for sub_task in sub_tasks {
                let res = self.execute_task(&sub_task).await;
                results.push(format!("Task {}: {}", sub_task.description, res));
            }

            let final_res = results.join("\n");
            self.save_result(task, &final_res).await;
            final_res
        } else {
            // Direct execution path (Tool usage)
            let result = self.execute_tools(task, &thought.tools_called).await;
            self.save_result(task, &result).await;
            result
        }
    }

    async fn think(&self, task: &Task) -> Thought {
        // Real task analysis using keyword extraction and pattern matching
        let desc_lower = task.description.to_lowercase();
        let mut tools = Vec::new();
        let mut reasoning = String::new();

        // Analyze task complexity and select appropriate tools
        let complexity_indicators = ["and", "then", "also", "both", "multiple"];
        let is_complex = complexity_indicators.iter().any(|i| desc_lower.contains(i));

        if is_complex && task.depth < 3 {
            tools.push("recurse".to_string());
            reasoning = format!(
                "Task contains complexity indicators ({}), decomposing at depth {}",
                complexity_indicators
                    .iter()
                    .filter(|i| desc_lower.contains(*i))
                    .copied()
                    .collect::<Vec<_>>()
                    .join(", "),
                task.depth
            );
        } else {
            let has_why = desc_lower.contains("why")
                || desc_lower.contains("attention")
                || desc_lower.contains("anomaly")
                || desc_lower.contains("cause");
            let has_search = desc_lower.contains("search")
                || desc_lower.contains("find")
                || desc_lower.contains("similar");

            // Select tools based on task content
            if desc_lower.contains("sql")
                || desc_lower.contains("query")
                || desc_lower.contains("select")
                || desc_lower.contains("insert")
                || desc_lower.contains("update")
            {
                tools.push("sql_query".to_string());
                reasoning.push_str("SQL-related keywords detected. ");
            }
            if has_why {
                tools.push("why_attention".to_string());
                reasoning.push_str("Why/attention keywords detected. ");
                if has_search {
                    tools.push("why_which".to_string());
                    reasoning.push_str("Why+similarity keywords detected. ");
                }
            } else if has_search {
                tools.push("vector_search".to_string());
                reasoning.push_str("Search-related keywords detected. ");
            }
            if desc_lower.contains("graph")
                || desc_lower.contains("path")
                || desc_lower.contains("connected")
            {
                tools.push("graph_query".to_string());
                reasoning.push_str("Graph-related keywords detected. ");
            }
            if desc_lower.contains("time")
                || desc_lower.contains("trend")
                || desc_lower.contains("series")
            {
                tools.push("timeseries_analysis".to_string());
                reasoning.push_str("Timeseries-related keywords detected. ");
            }
            if tools.is_empty() {
                tools.push("general_reasoning".to_string());
                reasoning = "No specific tool keywords found, using general reasoning.".to_string();
            }
        }

        Thought {
            task_id: task.id.clone(),
            content: format!("Analyzing: {}", task.description),
            reasoning,
            tools_called: tools,
        }
    }

    async fn decompose(&self, task: &Task) -> Vec<Task> {
        // Intelligent decomposition based on conjunctions and logical separators
        let separators = [" and ", " then ", " also ", "; "];

        for sep in separators {
            if task.description.contains(sep) {
                return task
                    .description
                    .split(sep)
                    .map(|part| Task {
                        id: uuid::Uuid::new_v4().to_string(),
                        description: part.trim().to_string(),
                        parent_id: Some(task.id.clone()),
                        status: TaskStatus::Pending,
                        result: None,
                        depth: task.depth + 1,
                    })
                    .collect();
            }
        }

        // If no separator found, return single sub-task
        vec![Task {
            id: uuid::Uuid::new_v4().to_string(),
            description: task.description.clone(),
            parent_id: Some(task.id.clone()),
            status: TaskStatus::Pending,
            result: None,
            depth: task.depth + 1,
        }]
    }

    async fn execute_tools(&self, task: &Task, tools: &[String]) -> String {
        let mut results = Vec::new();

        for tool in tools {
            let result = match tool.as_str() {
                "sql_query" => self.run_sql_tool(&task.description).await,
                "why_attention" => self.run_why_attention_tool().await,
                "why_which" | "vector_search" => self.run_similarity_tool(&task.description).await,
                "graph_query" => self.run_graph_tool(&task.description).await,
                "timeseries_analysis" => self.run_timeseries_tool().await,
                "general_reasoning" => {
                    let node_count = self.graph.node_count().await;
                    let atom_count = self.nucleus.count().await;
                    let engine_attached = self.engine.read().await.is_some();
                    let why_attached = self.why.read().await.is_some();
                    format!(
                        "Analysis: '{}' (graph_nodes={}, nucleus_atoms={}, engine_attached={}, why_attached={})",
                        task.description, node_count, atom_count, engine_attached, why_attached
                    )
                }
                _ => format!("Executed {}: unknown tool", tool),
            };
            results.push(result);
        }

        results.join("\n")
    }

    async fn run_sql_tool(&self, description: &str) -> String {
        let engine = match self.engine.read().await.clone() {
            Some(engine) => engine,
            None => return "SQL engine not attached".to_string(),
        };

        let mut tables = engine.list_tables().await;
        tables.sort();

        let (sql, table_label) = if let Some(literal_sql) = extract_select_sql(description) {
            let sql_lower = literal_sql.to_lowercase();
            let matched = tables
                .iter()
                .find(|t| sql_lower.contains(&t.to_lowercase()))
                .cloned()
                .unwrap_or_else(|| "query".to_string());
            (literal_sql, matched)
        } else {
            let desc_lower = description.to_lowercase();
            let chosen = tables
                .iter()
                .find(|t| desc_lower.contains(&t.to_lowercase()))
                .or_else(|| tables.first());
            match chosen {
                Some(table) => (
                    format!("SELECT * FROM {} LIMIT 5", quote_ident(table)),
                    table.clone(),
                ),
                None => return "SQL Result: no tables registered".to_string(),
            }
        };

        match engine.query(&sql).await {
            Ok(df) => match df.collect().await {
                Ok(batches) => {
                    let row_count: usize = batches.iter().map(|b| b.num_rows()).sum();
                    match batches_to_json_sample(&batches, 5) {
                        Ok(sample) => {
                            format!("SQL Result ({}): {} row(s) {}", table_label, row_count, sample)
                        }
                        Err(err) => format!(
                            "SQL Result ({}): {} row(s) (json error: {})",
                            table_label, row_count, err
                        ),
                    }
                }
                Err(err) => format!("SQL Error ({}): {}", table_label, err),
            },
            Err(err) => format!("SQL Error ({}): {}", table_label, err),
        }
    }

    async fn run_why_attention_tool(&self) -> String {
        let why = self.why.read().await.clone();
        if let Some(why) = why {
            let items = why.attention(0.5).await;
            if items.is_empty() {
                return "Why Attention: 0 high-spin items (min_spin=0.5)".to_string();
            }
            let summary: Vec<String> = items
                .iter()
                .take(5)
                .map(|item| {
                    let reason = item
                        .why
                        .cause
                        .as_ref()
                        .map(|c| c.reason.as_str())
                        .unwrap_or("none");
                    format!(
                        "{} (spin={:.2}, reason={})",
                        item.which.id, item.why.spin, reason
                    )
                })
                .collect();
            format!(
                "Why Attention: {} high-spin item(s): {}",
                items.len(),
                summary.join("; ")
            )
        } else {
            let mut atoms = self.nucleus.get_high_spin(0.5).await;
            atoms.sort_by(|a, b| {
                b.spin
                    .abs()
                    .partial_cmp(&a.spin.abs())
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            if atoms.is_empty() {
                return "Why Attention (Nucleus): 0 high-spin atoms (min_spin=0.5)".to_string();
            }
            let summary: Vec<String> = atoms
                .iter()
                .take(5)
                .map(|atom| {
                    let reason = atom
                        .last_cause
                        .as_ref()
                        .map(|c| c.reason.as_str())
                        .unwrap_or("none");
                    format!("{} (spin={:.2}, reason={})", atom.id, atom.spin, reason)
                })
                .collect();
            format!(
                "Why Attention (Nucleus): {} high-spin atom(s): {}",
                atoms.len(),
                summary.join("; ")
            )
        }
    }

    async fn run_similarity_tool(&self, query: &str) -> String {
        let why = match self.why.read().await.clone() {
            Some(why) => why,
            None => return "Knowledge walk not attached for similarity search".to_string(),
        };

        let hits = why.which_similar(query, 5).await;
        if hits.is_empty() {
            return "Vector Search (hash-384): 0 hits".to_string();
        }
        let model = hits[0].model.clone();
        let summary: Vec<String> = hits
            .iter()
            .map(|hit| {
                let label = hit.label.as_deref().unwrap_or("-");
                format!("{} (score={:.3}, label={})", hit.id, hit.score, label)
            })
            .collect();
        format!(
            "Vector Search ({}): {} hit(s): {}",
            model,
            hits.len(),
            summary.join("; ")
        )
    }

    async fn run_graph_tool(&self, description: &str) -> String {
        if let Some(cypher) = extract_cypher_query(description) {
            return match self.graph.execute_cypher(&cypher).await {
                Ok(nodes) => {
                    let ids: Vec<&str> = nodes.iter().take(5).map(|n| n.id.as_str()).collect();
                    format!(
                        "Graph Query (cypher): {} node(s) [{}]",
                        nodes.len(),
                        ids.join(", ")
                    )
                }
                Err(err) => format!("Graph Query Error: {}", err),
            };
        }

        let node_count = self.graph.node_count().await;
        let edge_count = self.graph.edge_count().await;
        let (nodes, _edges) = self.graph.dump_graph().await;
        let mut node_summaries: Vec<String> = nodes
            .iter()
            .map(|n| {
                if n.labels.is_empty() {
                    n.id.clone()
                } else {
                    format!("{}:{}", n.id, n.labels.join("|"))
                }
            })
            .collect();
        node_summaries.sort();
        node_summaries.truncate(5);
        format!(
            "Graph Query: {} node(s), {} edge(s), top nodes: [{}]",
            node_count,
            edge_count,
            node_summaries.join(", ")
        )
    }

    async fn run_timeseries_tool(&self) -> String {
        let atoms = self.nucleus.list_atoms().await;
        let high_spin_count = atoms.iter().filter(|a| a.spin.abs() >= 0.5).count();
        format!(
            "Timeseries Analysis: {} nucleus atom(s) observed, {} high-spin (|spin| >= 0.5)",
            atoms.len(),
            high_spin_count
        )
    }

    async fn save_result(&self, task: &Task, result: &str) {
        // Save to context for future reference
        let mut ctx = self.context.write().await;
        ctx.add_observation(&format!("Completed [{}]: {}", task.description, result));
        tracing::debug!(
            task_id = %task.id,
            "RLM task completed [{}]: {}",
            task.description,
            result
        );
    }
}

fn find_ascii_ci(haystack: &str, needle: &str) -> Option<usize> {
    let nb = needle.as_bytes();
    if nb.is_empty() || nb.len() > haystack.len() {
        return None;
    }
    haystack
        .as_bytes()
        .windows(nb.len())
        .position(|window| window.eq_ignore_ascii_case(nb))
}

fn extract_select_sql(description: &str) -> Option<String> {
    let bytes = description.as_bytes();
    let needle = b"select";
    if bytes.len() < needle.len() {
        return None;
    }
    for i in 0..=bytes.len() - needle.len() {
        let preceded_ok =
            i == 0 || (!bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_');
        let followed_ok = bytes
            .get(i + needle.len())
            .map(|b| b.is_ascii_whitespace())
            .unwrap_or(false);
        if preceded_ok && followed_ok && bytes[i..i + needle.len()].eq_ignore_ascii_case(needle) {
            let sql = description[i..].trim().trim_end_matches(';').trim();
            if !sql.is_empty() {
                return Some(sql.to_string());
            }
        }
    }
    None
}

fn extract_cypher_query(description: &str) -> Option<String> {
    let idx = find_ascii_ci(description, "match ")?;
    let trimmed = description[idx..].trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return None;
    }
    let normalized = if trimmed.len() >= 6 && trimmed[..6].eq_ignore_ascii_case("match ") {
        format!("MATCH {}", &trimmed[6..])
    } else {
        trimmed.to_string()
    };
    Some(normalized)
}

fn quote_ident(name: &str) -> String {
    if name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.is_empty()
    {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

fn batches_to_json_sample(batches: &[RecordBatch], limit: usize) -> Result<String, String> {
    if batches.is_empty() || limit == 0 {
        return Ok("[]".to_string());
    }
    let mut remaining = limit;
    let mut sliced = Vec::new();
    for batch in batches {
        if remaining == 0 {
            break;
        }
        let n = batch.num_rows();
        if n == 0 {
            continue;
        }
        let take = n.min(remaining);
        sliced.push(batch.slice(0, take));
        remaining -= take;
    }
    if sliced.is_empty() {
        return Ok("[]".to_string());
    }
    let refs: Vec<&RecordBatch> = sliced.iter().collect();
    let mut buf = Vec::new();
    let mut writer = ArrayWriter::new(&mut buf);
    writer.write_batches(&refs).map_err(|e| e.to_string())?;
    writer.finish().map_err(|e| e.to_string())?;
    String::from_utf8(buf).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::why::KnowledgeWalk;
    use crate::engine::EngineConfig;
    use crate::knowledge::{KnowledgeGraph, KnowledgeSnapshot, SharedKnowledgeGraph};
    use crate::nucleus::{Cause, CauseSource};
    use arrow::array::{Float64Array, Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use std::collections::HashMap;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_agent_executes_real_sql_graph_and_why() {
        let temp_dir = TempDir::new().unwrap();
        let engine = Arc::new(
            MiracleEngine::with_config(EngineConfig {
                data_dir: temp_dir.path().to_string_lossy().to_string(),
                ..Default::default()
            })
            .await
            .unwrap(),
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("item", DataType::Utf8, false),
            Field::new("amount", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["widget", "gadget"])),
                Arc::new(Float64Array::from(vec![42.5, 99.0])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("orders", Arc::new(table))
            .unwrap();

        let nucleus = Arc::new(NucleusSystem::new());
        nucleus
            .upsert_signal(
                "order_spike",
                serde_json::json!({"label": "Order volume spike", "table": "orders"}),
                0.92,
                Cause::new(CauseSource::Sql, "unexpected order surge").with_source_id("orders"),
            )
            .await;

        let graph = Arc::new(GraphDb::new());
        let mut alice_props = HashMap::new();
        alice_props.insert("name".to_string(), serde_json::json!("Alice"));
        graph
            .create_node("alice", vec!["Person".to_string()], alice_props)
            .await;
        let mut bob_props = HashMap::new();
        bob_props.insert("name".to_string(), serde_json::json!("Bob"));
        graph
            .create_node("bob", vec!["Person".to_string()], bob_props)
            .await;
        graph
            .create_edge("alice", "bob", "KNOWS", HashMap::new())
            .await
            .unwrap();

        let mut snapshot = KnowledgeSnapshot::default();
        snapshot.include_nucleus(&nucleus).await;
        snapshot.include_graph(&graph).await;
        let kg = KnowledgeGraph::project(&snapshot);
        let shared = SharedKnowledgeGraph::new(kg);
        let why: Arc<dyn WhyWalk> = Arc::new(KnowledgeWalk::new(shared));

        let agent = RecursiveAgent::new(nucleus.clone(), graph.clone());
        agent.attach_engine(engine).await;
        agent.attach_why(why).await;

        // Real SQL via table auto-selection
        let sql_res = agent.run("query orders").await;
        assert!(sql_res.contains("orders"), "expected table name in: {}", sql_res);
        assert!(sql_res.contains("2 row(s)"), "expected 2 rows in: {}", sql_res);
        assert!(sql_res.contains("widget"), "expected real row data in: {}", sql_res);
        assert!(!sql_res.contains("5 rows returned"), "unexpected stub: {}", sql_res);

        // Real SQL via literal SELECT
        let literal_sql_res = agent.run("SELECT * FROM orders").await;
        assert!(
            literal_sql_res.contains("2 row(s)"),
            "expected 2 rows in: {}",
            literal_sql_res
        );
        assert!(
            literal_sql_res.contains("gadget"),
            "expected real row data in: {}",
            literal_sql_res
        );

        // Real Why attention
        let why_res = agent.run("why attention").await;
        assert!(
            why_res.contains("order_spike"),
            "expected real atom id in: {}",
            why_res
        );
        assert!(
            why_res.contains("unexpected order surge"),
            "expected real cause reason in: {}",
            why_res
        );

        // Real similarity search via hash-384
        let sim_res = agent.run("similar order volume spike").await;
        assert!(
            sim_res.contains("hash-384"),
            "expected hash-384 model in: {}",
            sim_res
        );
        assert!(
            sim_res.contains("order_spike"),
            "expected matching entity in: {}",
            sim_res
        );
        assert!(
            !sim_res.contains("Found 8 similar documents"),
            "unexpected stub: {}",
            sim_res
        );

        // Real Why + similarity pairing
        let why_which_res = agent.run("find why anomaly").await;
        assert!(
            why_which_res.contains("order_spike"),
            "expected atom id in why_which: {}",
            why_which_res
        );
        assert!(
            why_which_res.contains("hash-384"),
            "expected hash-384 hits in why_which: {}",
            why_which_res
        );

        // Real Graph summary
        let graph_res = agent.run("graph summary").await;
        assert!(
            graph_res.contains("2 node(s)"),
            "expected 2 nodes in: {}",
            graph_res
        );
        assert!(
            graph_res.contains("1 edge(s)"),
            "expected 1 edge in: {}",
            graph_res
        );
        assert!(graph_res.contains("alice"), "expected node id in: {}", graph_res);
        assert!(
            !graph_res.contains("Found 3 connected nodes"),
            "unexpected stub: {}",
            graph_res
        );

        // Real Graph Cypher execution
        let cypher_res = agent.run("graph MATCH (n:Person)").await;
        assert!(
            cypher_res.contains("2 node(s)"),
            "expected 2 Person nodes in: {}",
            cypher_res
        );
        assert!(cypher_res.contains("bob"), "expected bob in: {}", cypher_res);

        // Real timeseries / Nucleus count (no fake +12%)
        let ts_res = agent.run("time trend").await;
        assert!(
            ts_res.contains("1 nucleus atom(s)"),
            "expected 1 atom in: {}",
            ts_res
        );
        assert!(
            ts_res.contains("1 high-spin"),
            "expected 1 high-spin atom in: {}",
            ts_res
        );
        assert!(!ts_res.contains("+12%"), "unexpected stub: {}", ts_res);
    }
}
