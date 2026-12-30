//! Workflow Module - Task orchestration and workflows

pub mod dag;
pub mod triggers;

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Workflow definition
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Workflow {
    pub id: String,
    pub name: String,
    pub description: String,
    pub steps: Vec<WorkflowStep>,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Workflow step
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkflowStep {
    pub id: String,
    pub name: String,
    pub step_type: StepType,
    pub config: serde_json::Value,
    pub on_success: Option<String>, // next step id
    pub on_failure: Option<String>, // step id or "abort"
    pub timeout_seconds: u64,
    pub retries: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum StepType {
    Query { sql: String },
    Transform { expression: String },
    Condition { expression: String },
    Parallel { steps: Vec<String> },
    Wait { seconds: u64 },
    Webhook { url: String, method: String },
    Script { language: String, code: String },
}

/// Workflow execution
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkflowExecution {
    pub id: String,
    pub workflow_id: String,
    pub status: ExecutionStatus,
    pub current_step: Option<String>,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub context: HashMap<String, serde_json::Value>,
    pub step_results: HashMap<String, StepResult>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum ExecutionStatus {
    Pending,
    Running,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

/// Step execution result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StepResult {
    pub step_id: String,
    pub status: ExecutionStatus,
    pub output: Option<serde_json::Value>,
    pub error: Option<String>,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub retries: u32,
}

/// Workflow engine
pub struct WorkflowEngine {
    workflows: RwLock<HashMap<String, Workflow>>,
    executions: RwLock<HashMap<String, WorkflowExecution>>,
    engine: RwLock<Option<Arc<crate::engine::MiracleEngine>>>,
}

impl WorkflowEngine {
    pub fn new() -> Self {
        Self {
            workflows: RwLock::new(HashMap::new()),
            executions: RwLock::new(HashMap::new()),
            engine: RwLock::new(None),
        }
    }

    /// Attach a SQL execution engine for `StepType::Query` steps.
    pub async fn attach_engine(&self, engine: Arc<crate::engine::MiracleEngine>) {
        let mut guard = self.engine.write().await;
        *guard = Some(engine);
    }

    /// Register a workflow
    pub async fn register(&self, workflow: Workflow) {
        let mut workflows = self.workflows.write().await;
        workflows.insert(workflow.id.clone(), workflow);
    }

    /// Start a workflow execution
    pub async fn start(
        &self,
        workflow_id: &str,
        context: HashMap<String, serde_json::Value>,
    ) -> Result<String, String> {
        let workflows = self.workflows.read().await;
        let workflow = workflows.get(workflow_id).ok_or("Workflow not found")?;

        let first_step = workflow.steps.first().map(|s| s.id.clone());

        let execution = WorkflowExecution {
            id: uuid::Uuid::new_v4().to_string(),
            workflow_id: workflow_id.to_string(),
            status: ExecutionStatus::Running,
            current_step: first_step,
            started_at: chrono::Utc::now().timestamp(),
            finished_at: None,
            context,
            step_results: HashMap::new(),
        };

        let execution_id = execution.id.clone();
        drop(workflows);

        let mut executions = self.executions.write().await;
        executions.insert(execution_id.clone(), execution);

        Ok(execution_id)
    }

    /// Execute the next step
    pub async fn execute_step(&self, execution_id: &str) -> Result<StepResult, String> {
        // Snapshot step definition and context without holding locks across async work.
        let (current_step_id, workflow_id, context) = {
            let executions = self.executions.read().await;
            let execution = executions
                .get(execution_id)
                .ok_or("Execution not found")?;
            let current_step_id = execution.current_step.clone().ok_or("No current step")?;
            (
                current_step_id,
                execution.workflow_id.clone(),
                execution.context.clone(),
            )
        };

        let (step, workflow_steps) = {
            let workflows = self.workflows.read().await;
            let workflow = workflows.get(&workflow_id).ok_or("Workflow not found")?;
            let steps_map: HashMap<String, WorkflowStep> = workflow
                .steps
                .iter()
                .map(|s| (s.id.clone(), s.clone()))
                .collect();
            let step = steps_map
                .get(&current_step_id)
                .cloned()
                .ok_or("Step not found")?;
            (step, steps_map)
        };

        let started_at = chrono::Utc::now().timestamp();

        // Execute step with retry loop honoring `step.retries`.
        let mut retries_used: u32 = 0;
        let mut final_result: Result<(serde_json::Value, Vec<(String, serde_json::Value)>), String> =
            Err("Step was not executed".to_string());

        for attempt in 0..=step.retries {
            match self.run_step(&step, &context, &workflow_steps).await {
                Ok(ok) => {
                    retries_used = attempt;
                    final_result = Ok(ok);
                    break;
                }
                Err(err) => {
                    retries_used = attempt;
                    final_result = Err(err);
                }
            }
        }

        let finished_at = chrono::Utc::now().timestamp();

        let (output, error, context_updates) = match final_result {
            Ok((v, updates)) => (Some(v), None, updates),
            Err(e) => (None, Some(e), Vec::new()),
        };

        // Update execution
        let step_result = StepResult {
            step_id: current_step_id.clone(),
            status: if error.is_none() {
                ExecutionStatus::Completed
            } else {
                ExecutionStatus::Failed
            },
            output,
            error,
            started_at,
            finished_at: Some(finished_at),
            retries: retries_used,
        };

        let mut executions = self.executions.write().await;
        let execution = executions
            .get_mut(execution_id)
            .ok_or("Execution not found")?;

        for (k, v) in context_updates {
            execution.context.insert(k, v);
        }

        execution
            .step_results
            .insert(current_step_id.clone(), step_result.clone());

        // Determine next step
        if step_result.status == ExecutionStatus::Completed {
            execution.current_step = step.on_success.clone();
        } else {
            execution.current_step = step.on_failure.clone();
        }

        if execution.current_step.is_none() {
            execution.status = step_result.status;
            execution.finished_at = Some(finished_at);
        }

        Ok(step_result)
    }

    /// Run a single step, returning its JSON output and any context updates to apply on success.
    #[async_recursion::async_recursion]
    async fn run_step(
        &self,
        step: &WorkflowStep,
        context: &HashMap<String, serde_json::Value>,
        workflow_steps: &HashMap<String, WorkflowStep>,
    ) -> Result<(serde_json::Value, Vec<(String, serde_json::Value)>), String> {
        match &step.step_type {
            StepType::Query { sql } => {
                let engine = {
                    let guard = self.engine.read().await;
                    guard.clone()
                }
                .ok_or_else(|| "SQL engine not attached".to_string())?;

                let df = engine
                    .query(sql)
                    .await
                    .map_err(|e| format!("Query failed: {}", e))?;
                let batches = df
                    .collect()
                    .await
                    .map_err(|e| format!("Failed to collect query results: {}", e))?;
                let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

                Ok((
                    serde_json::json!({
                        "executed": sql,
                        "row_count": total_rows,
                    }),
                    Vec::new(),
                ))
            }
            StepType::Transform { expression } => apply_transform(expression, context),
            StepType::Condition { expression } => {
                let matched = eval_condition(expression, context);
                Ok((serde_json::json!({"result": matched}), Vec::new()))
            }
            StepType::Parallel { steps } => {
                let futs = steps.iter().map(|sub_id| async move {
                    if sub_id == &step.id {
                        return Err(format!("Parallel step '{}' cannot reference itself", sub_id));
                    }
                    let sub_step = workflow_steps
                        .get(sub_id)
                        .ok_or_else(|| format!("Parallel sub-step '{}' not found", sub_id))?;
                    self.run_step(sub_step, context, workflow_steps)
                        .await
                        .map(|(val, updates)| {
                            (
                                serde_json::json!({
                                    "step_id": sub_id,
                                    "output": val,
                                }),
                                updates,
                            )
                        })
                        .map_err(|e| format!("Parallel sub-step '{}' failed: {}", sub_id, e))
                });

                let outcomes = futures::future::join_all(futs).await;
                let mut results = Vec::with_capacity(outcomes.len());
                let mut all_updates = Vec::new();
                for outcome in outcomes {
                    let (val, updates) = outcome?;
                    results.push(val);
                    all_updates.extend(updates);
                }

                Ok((
                    serde_json::json!({
                        "parallel_steps": results.len(),
                        "results": results,
                    }),
                    all_updates,
                ))
            }
            StepType::Wait { seconds } => {
                tokio::time::sleep(std::time::Duration::from_secs(*seconds)).await;
                Ok((serde_json::json!({"waited": seconds}), Vec::new()))
            }
            StepType::Webhook { url, method } => {
                let client = reqwest::Client::new();
                let req = match method.trim().to_ascii_uppercase().as_str() {
                    "GET" => client.get(url),
                    "POST" => client.post(url).json(context),
                    "PUT" => client.put(url).json(context),
                    "DELETE" => client.delete(url),
                    other => {
                        return Err(format!("Unsupported webhook HTTP method: {}", other));
                    }
                };
                let resp = req
                    .send()
                    .await
                    .map_err(|e| format!("Webhook request to {} failed: {}", url, e))?;
                Ok((
                    serde_json::json!({
                        "url": url,
                        "status": resp.status().as_u16(),
                    }),
                    Vec::new(),
                ))
            }
            StepType::Script { language, code: _ } => Err(format!(
                "Unsupported script runtime '{}': script execution is not enabled",
                language
            )),
        }
    }

    /// Pause an execution
    pub async fn pause(&self, execution_id: &str) -> Result<(), String> {
        let mut executions = self.executions.write().await;
        let execution = executions
            .get_mut(execution_id)
            .ok_or("Execution not found")?;
        execution.status = ExecutionStatus::Paused;
        Ok(())
    }

    /// Resume a paused execution
    pub async fn resume(&self, execution_id: &str) -> Result<(), String> {
        let mut executions = self.executions.write().await;
        let execution = executions
            .get_mut(execution_id)
            .ok_or("Execution not found")?;
        if execution.status == ExecutionStatus::Paused {
            execution.status = ExecutionStatus::Running;
        }
        Ok(())
    }

    /// Cancel an execution
    pub async fn cancel(&self, execution_id: &str) -> Result<(), String> {
        let mut executions = self.executions.write().await;
        let execution = executions
            .get_mut(execution_id)
            .ok_or("Execution not found")?;
        execution.status = ExecutionStatus::Cancelled;
        execution.finished_at = Some(chrono::Utc::now().timestamp());
        Ok(())
    }

    /// Get execution status
    pub async fn get_execution(&self, execution_id: &str) -> Option<WorkflowExecution> {
        let executions = self.executions.read().await;
        executions.get(execution_id).cloned()
    }

    /// List workflows
    pub async fn list_workflows(&self) -> Vec<Workflow> {
        let workflows = self.workflows.read().await;
        workflows.values().cloned().collect()
    }

    /// List executions for a workflow
    pub async fn list_executions(&self, workflow_id: &str) -> Vec<WorkflowExecution> {
        let executions = self.executions.read().await;
        executions
            .values()
            .filter(|e| e.workflow_id == workflow_id)
            .cloned()
            .collect()
    }
}

impl Default for WorkflowEngine {
    fn default() -> Self {
        Self::new()
    }
}

/// Evaluate a condition expression against the workflow execution context.
///
/// Supports:
/// - `key == val`
/// - `key != val`
/// - `key > num`, `key < num`, `key >= num`, `key <= num`
/// - bare truthy lookup (`bool == true`, non-zero number, non-empty string)
pub fn eval_condition(expression: &str, context: &HashMap<String, serde_json::Value>) -> bool {
    let expr = expression.trim();
    if expr.is_empty() {
        return false;
    }

    for op in ["==", "!=", ">=", "<=", ">", "<"] {
        if let Some((lhs, rhs)) = expr.split_once(op) {
            let key = lhs.trim();
            let rhs = rhs.trim();
            return match op {
                "==" => context
                    .get(key)
                    .map(|v| values_equal(v, rhs))
                    .unwrap_or(false),
                "!=" => match context.get(key) {
                    Some(v) => !values_equal(v, rhs),
                    None => !strip_quotes(rhs).0.eq_ignore_ascii_case("null"),
                },
                ">" | "<" | ">=" | "<=" => {
                    let Some(val) = context.get(key) else {
                        return false;
                    };
                    let (Some(a), Ok(b)) = (value_as_f64(val), strip_quotes(rhs).0.parse::<f64>())
                    else {
                        return false;
                    };
                    match op {
                        ">" => a > b,
                        "<" => a < b,
                        ">=" => a >= b,
                        "<=" => a <= b,
                        _ => false,
                    }
                }
                _ => false,
            };
        }
    }

    // Bare truthy lookup
    match context.get(expr) {
        Some(serde_json::Value::Bool(b)) => *b,
        Some(serde_json::Value::Number(n)) => n.as_f64().map(|f| f != 0.0).unwrap_or(false),
        Some(serde_json::Value::String(s)) => !s.is_empty(),
        Some(serde_json::Value::Array(a)) => !a.is_empty(),
        Some(serde_json::Value::Object(o)) => !o.is_empty(),
        Some(serde_json::Value::Null) | None => false,
    }
}

fn strip_quotes(s: &str) -> (&str, bool) {
    let trimmed = s.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        return (&trimmed[1..trimmed.len() - 1], true);
    }
    (trimmed, false)
}

fn value_to_string(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Null => "null".to_string(),
        other => other.to_string(),
    }
}

fn value_as_f64(v: &serde_json::Value) -> Option<f64> {
    match v {
        serde_json::Value::Number(n) => n.as_f64(),
        serde_json::Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn values_equal(val: &serde_json::Value, rhs_raw: &str) -> bool {
    let (rhs, is_quoted) = strip_quotes(rhs_raw);
    if is_quoted {
        return val
            .as_str()
            .map(|s| s == rhs)
            .unwrap_or_else(|| value_to_string(val) == rhs);
    }
    match val {
        serde_json::Value::String(s) => s == rhs,
        serde_json::Value::Bool(b) => rhs.parse::<bool>().map(|rb| *b == rb).unwrap_or(false),
        serde_json::Value::Number(n) => match (n.as_f64(), rhs.parse::<f64>()) {
            (Some(a), Ok(b)) => a == b,
            _ => n.to_string() == rhs,
        },
        serde_json::Value::Null => rhs.eq_ignore_ascii_case("null"),
        other => other.to_string() == rhs,
    }
}

fn apply_transform(
    expression: &str,
    context: &HashMap<String, serde_json::Value>,
) -> Result<(serde_json::Value, Vec<(String, serde_json::Value)>), String> {
    let expr = expression.trim();
    if let Some(rest) = expr.strip_prefix("set ") {
        let (key_raw, val_raw) = rest
            .split_once('=')
            .ok_or_else(|| format!("Invalid transform 'set' syntax: '{}'", expr))?;
        let key = key_raw.trim();
        if key.is_empty() {
            return Err("Transform 'set' requires a non-empty key".to_string());
        }
        let val_trimmed = val_raw.trim();
        let value = match serde_json::from_str::<serde_json::Value>(val_trimmed) {
            Ok(v) => v,
            Err(_) => {
                let (unquoted, _) = strip_quotes(val_trimmed);
                serde_json::Value::String(unquoted.to_string())
            }
        };
        return Ok((
            serde_json::json!({
                "transformed": true,
                "operation": "set",
                "key": key,
                "value": value,
            }),
            vec![(key.to_string(), value)],
        ));
    }

    if let Some(rest) = expr.strip_prefix("copy ") {
        let (src_raw, dst_raw) = rest
            .split_once("->")
            .ok_or_else(|| format!("Invalid transform 'copy' syntax: '{}'", expr))?;
        let src = src_raw.trim();
        let dst = dst_raw.trim();
        if src.is_empty() || dst.is_empty() {
            return Err("Transform 'copy' requires non-empty source and destination keys".to_string());
        }
        let value = context
            .get(src)
            .cloned()
            .ok_or_else(|| format!("Transform 'copy' source key '{}' not found in context", src))?;
        return Ok((
            serde_json::json!({
                "transformed": true,
                "operation": "copy",
                "src": src,
                "dst": dst,
                "value": value,
            }),
            vec![(dst.to_string(), value)],
        ));
    }

    Err(format!("Unsupported transform expression: '{}'", expr))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_step(id: &str, step_type: StepType, on_success: Option<&str>, retries: u32) -> WorkflowStep {
        WorkflowStep {
            id: id.to_string(),
            name: id.to_string(),
            step_type,
            config: serde_json::json!({}),
            on_success: on_success.map(|s| s.to_string()),
            on_failure: None,
            timeout_seconds: 30,
            retries,
        }
    }

    #[test]
    fn test_workflow_condition_evaluates_context() {
        let mut ctx = HashMap::new();
        ctx.insert("status".to_string(), serde_json::json!("active"));
        ctx.insert("count".to_string(), serde_json::json!(10));
        ctx.insert("zero".to_string(), serde_json::json!(0));
        ctx.insert("enabled".to_string(), serde_json::json!(true));
        ctx.insert("disabled".to_string(), serde_json::json!(false));
        ctx.insert("empty".to_string(), serde_json::json!(""));
        ctx.insert("label".to_string(), serde_json::json!("ok"));

        // Equality / inequality
        assert!(eval_condition("status == active", &ctx));
        assert!(eval_condition("status == \"active\"", &ctx));
        assert!(!eval_condition("status == pending", &ctx));
        assert!(eval_condition("status != pending", &ctx));
        assert!(!eval_condition("status != active", &ctx));

        // Numeric comparisons
        assert!(eval_condition("count > 5", &ctx));
        assert!(!eval_condition("count > 10", &ctx));
        assert!(eval_condition("count >= 10", &ctx));
        assert!(eval_condition("count < 20", &ctx));
        assert!(eval_condition("count <= 10", &ctx));
        assert!(!eval_condition("missing > 0", &ctx));

        // Bare truthy lookups and false branches
        assert!(eval_condition("enabled", &ctx));
        assert!(!eval_condition("disabled", &ctx));
        assert!(eval_condition("count", &ctx));
        assert!(!eval_condition("zero", &ctx));
        assert!(eval_condition("label", &ctx));
        assert!(!eval_condition("empty", &ctx));
        assert!(!eval_condition("nonexistent", &ctx));
    }

    #[tokio::test]
    async fn test_workflow_query_and_parallel_execute_real_engine() {
        let tmp = tempfile::tempdir().unwrap();
        let config = crate::engine::EngineConfig {
            data_dir: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        let engine = Arc::new(
            crate::engine::MiracleEngine::with_config(config)
                .await
                .unwrap(),
        );

        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int32, false),
            arrow::datatypes::Field::new("name", arrow::datatypes::DataType::Utf8, false),
        ]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow::array::Int32Array::from(vec![1, 2])),
                Arc::new(arrow::array::StringArray::from(vec!["alpha", "beta"])),
            ],
        )
        .unwrap();
        let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("workflow_items", Arc::new(table))
            .unwrap();

        let wf_engine = WorkflowEngine::new();
        wf_engine.attach_engine(engine).await;

        let workflow = Workflow {
            id: "wf-real-query".to_string(),
            name: "Query and Parallel".to_string(),
            description: "Executes real SQL query and parallel sub-steps".to_string(),
            steps: vec![
                make_step(
                    "q1",
                    StepType::Query {
                        sql: "SELECT id, name FROM workflow_items".to_string(),
                    },
                    Some("p1"),
                    0,
                ),
                make_step(
                    "p1",
                    StepType::Parallel {
                        steps: vec!["q2".to_string(), "c1".to_string()],
                    },
                    None,
                    0,
                ),
                make_step(
                    "q2",
                    StepType::Query {
                        sql: "SELECT id FROM workflow_items".to_string(),
                    },
                    None,
                    0,
                ),
                make_step(
                    "c1",
                    StepType::Condition {
                        expression: "ready == true".to_string(),
                    },
                    None,
                    0,
                ),
            ],
            created_at: 0,
            updated_at: 0,
        };

        wf_engine.register(workflow).await;

        let mut ctx = HashMap::new();
        ctx.insert("ready".to_string(), serde_json::json!(true));
        let exec_id = wf_engine.start("wf-real-query", ctx).await.unwrap();

        let r1 = wf_engine.execute_step(&exec_id).await.unwrap();
        assert_eq!(r1.status, ExecutionStatus::Completed);
        assert_eq!(r1.output.unwrap()["row_count"], serde_json::json!(2));

        let r2 = wf_engine.execute_step(&exec_id).await.unwrap();
        assert_eq!(r2.status, ExecutionStatus::Completed);
        let out2 = r2.output.unwrap();
        assert_eq!(out2["parallel_steps"], serde_json::json!(2));
        let results = out2["results"].as_array().unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0]["step_id"], serde_json::json!("q2"));
        assert_eq!(results[0]["output"]["row_count"], serde_json::json!(2));
        assert_eq!(results[1]["step_id"], serde_json::json!("c1"));
        assert_eq!(results[1]["output"]["result"], serde_json::json!(true));
    }

    #[tokio::test]
    async fn test_workflow_retries_failed_step() {
        let wf_engine = WorkflowEngine::new();
        let workflow = Workflow {
            id: "wf-retry".to_string(),
            name: "Retry Test".to_string(),
            description: "Verifies retries on failing step".to_string(),
            steps: vec![make_step(
                "s1",
                StepType::Script {
                    language: "python".to_string(),
                    code: "print('hi')".to_string(),
                },
                None,
                3,
            )],
            created_at: 0,
            updated_at: 0,
        };

        wf_engine.register(workflow).await;
        let exec_id = wf_engine.start("wf-retry", HashMap::new()).await.unwrap();

        let res = wf_engine.execute_step(&exec_id).await.unwrap();
        assert_eq!(res.status, ExecutionStatus::Failed);
        assert_eq!(res.retries, 3);
        assert!(res
            .error
            .unwrap()
            .contains("Unsupported script runtime"));
    }
}
