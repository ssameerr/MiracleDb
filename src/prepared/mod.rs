//! Prepared Module - Prepared statement management

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Prepared statement
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PreparedStatement {
    pub name: String,
    pub sql: String,
    pub param_types: Vec<String>,
    pub result_columns: Vec<ResultColumn>,
    pub created_at: i64,
    pub last_used: i64,
    pub execution_count: u64,
    pub total_time_ms: u64,
}

/// Result column info
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResultColumn {
    pub name: String,
    pub data_type: String,
    pub table: Option<String>,
    pub nullable: bool,
}

/// Bound parameters
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BoundParameters {
    pub statement_name: String,
    pub portal_name: Option<String>,
    pub parameters: Vec<serde_json::Value>,
    pub result_formats: Vec<ResultFormat>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum ResultFormat {
    Text,
    Binary,
}

/// Prepared statement manager (session-level)
pub struct PreparedManager {
    statements: RwLock<HashMap<String, PreparedStatement>>,
    portals: RwLock<HashMap<String, Portal>>,
}

/// Portal (bound statement)
#[derive(Clone, Debug)]
pub struct Portal {
    pub name: String,
    pub statement: PreparedStatement,
    pub parameters: Vec<serde_json::Value>,
    pub result_formats: Vec<ResultFormat>,
    pub rows_returned: u64,
    pub completed: bool,
}

impl PreparedManager {
    pub fn new() -> Self {
        Self {
            statements: RwLock::new(HashMap::new()),
            portals: RwLock::new(HashMap::new()),
        }
    }

    /// Prepare a statement
    pub async fn prepare(
        &self,
        name: &str,
        sql: &str,
        param_types: Vec<String>,
    ) -> Result<(), String> {
        let mut statements = self.statements.write().await;

        if statements.contains_key(name) {
            return Err(format!("Statement {} already exists", name));
        }

        let now = chrono::Utc::now().timestamp();

        let stmt = PreparedStatement {
            name: name.to_string(),
            sql: sql.to_string(),
            param_types,
            result_columns: vec![], // Would be parsed from SQL
            created_at: now,
            last_used: now,
            execution_count: 0,
            total_time_ms: 0,
        };

        statements.insert(name.to_string(), stmt);
        Ok(())
    }

    /// Deallocate a statement
    pub async fn deallocate(&self, name: &str) -> Result<(), String> {
        let mut statements = self.statements.write().await;
        statements
            .remove(name)
            .ok_or_else(|| format!("Statement {} not found", name))?;
        Ok(())
    }

    /// Deallocate all statements
    pub async fn deallocate_all(&self) {
        let mut statements = self.statements.write().await;
        statements.clear();
    }

    /// Get a prepared statement
    pub async fn get(&self, name: &str) -> Option<PreparedStatement> {
        let statements = self.statements.read().await;
        statements.get(name).cloned()
    }

    /// Bind parameters to create a portal
    pub async fn bind(&self, params: BoundParameters) -> Result<String, String> {
        let mut statements = self.statements.write().await;
        let stmt = statements
            .get_mut(&params.statement_name)
            .ok_or_else(|| format!("Statement {} not found", params.statement_name))?;

        // Validate parameter count
        if params.parameters.len() != stmt.param_types.len() {
            return Err(format!(
                "Expected {} parameters, got {}",
                stmt.param_types.len(),
                params.parameters.len()
            ));
        }

        stmt.last_used = chrono::Utc::now().timestamp();
        let stmt_clone = stmt.clone();
        drop(statements);

        let portal_name = params
            .portal_name
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        let portal = Portal {
            name: portal_name.clone(),
            statement: stmt_clone,
            parameters: params.parameters,
            result_formats: params.result_formats,
            rows_returned: 0,
            completed: false,
        };

        let mut portals = self.portals.write().await;
        portals.insert(portal_name.clone(), portal);

        Ok(portal_name)
    }

    /// Execute portal
    pub async fn execute(
        &self,
        portal_name: &str,
        max_rows: Option<u64>,
    ) -> Result<ExecuteResult, String> {
        let mut portals = self.portals.write().await;
        let portal = portals
            .get_mut(portal_name)
            .ok_or_else(|| format!("Portal {} not found", portal_name))?;

        if portal.completed {
            return Err("Portal already completed".to_string());
        }

        // Update statement stats
        {
            let mut statements = self.statements.write().await;
            if let Some(stmt) = statements.get_mut(&portal.statement.name) {
                stmt.execution_count += 1;
            }
        }

        // Simulated execution
        let rows = max_rows.unwrap_or(100);
        portal.rows_returned += rows;
        portal.completed = max_rows.is_none() || rows == 0;

        Ok(ExecuteResult {
            rows_affected: rows,
            portal_suspended: !portal.completed,
        })
    }

    /// Execute portal against a real MiracleEngine, safely substituting `$1`, `$2`, ... placeholders.
    pub async fn execute_with_engine(
        &self,
        portal_name: &str,
        max_rows: Option<u64>,
        engine: &crate::engine::MiracleEngine,
    ) -> Result<(ExecuteResult, Vec<arrow::record_batch::RecordBatch>), String> {
        let (stmt_name, sql, parameters) = {
            let portals = self.portals.read().await;
            let portal = portals
                .get(portal_name)
                .ok_or_else(|| format!("Portal {} not found", portal_name))?;

            if portal.completed {
                return Err("Portal already completed".to_string());
            }

            (
                portal.statement.name.clone(),
                portal.statement.sql.clone(),
                portal.parameters.clone(),
            )
        };

        let rendered_sql = substitute_parameters(&sql, &parameters)?;

        let started = std::time::Instant::now();
        let batches = engine
            .query(&rendered_sql)
            .await
            .map_err(|e| format!("Query failed: {}", e))?
            .collect()
            .await
            .map_err(|e| format!("Collect failed: {}", e))?;
        let elapsed_ms = started.elapsed().as_millis() as u64;

        let total_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let (out_batches, returned_rows, portal_suspended) = match max_rows {
            Some(limit) if total_rows > limit => {
                let mut remaining = limit as usize;
                let mut sliced = Vec::new();
                for batch in batches {
                    if remaining == 0 {
                        break;
                    }
                    if batch.num_rows() <= remaining {
                        remaining -= batch.num_rows();
                        sliced.push(batch);
                    } else {
                        sliced.push(batch.slice(0, remaining));
                        remaining = 0;
                    }
                }
                (sliced, limit, true)
            }
            _ => (batches, total_rows, false),
        };

        {
            let mut statements = self.statements.write().await;
            if let Some(stmt) = statements.get_mut(&stmt_name) {
                stmt.execution_count += 1;
                stmt.total_time_ms += elapsed_ms;
                stmt.last_used = chrono::Utc::now().timestamp();
            }
        }

        {
            let mut portals = self.portals.write().await;
            if let Some(portal) = portals.get_mut(portal_name) {
                portal.rows_returned += returned_rows;
                portal.completed = !portal_suspended;
            }
        }

        Ok((
            ExecuteResult {
                rows_affected: returned_rows,
                portal_suspended,
            },
            out_batches,
        ))
    }

    /// Close portal
    pub async fn close_portal(&self, name: &str) {
        let mut portals = self.portals.write().await;
        portals.remove(name);
    }

    /// List all prepared statements
    pub async fn list(&self) -> Vec<PreparedStatement> {
        let statements = self.statements.read().await;
        statements.values().cloned().collect()
    }

    /// Get statement statistics
    pub async fn get_stats(&self) -> Vec<StatementStats> {
        let statements = self.statements.read().await;
        statements
            .values()
            .map(|s| StatementStats {
                name: s.name.clone(),
                sql: s.sql.clone(),
                execution_count: s.execution_count,
                avg_time_ms: if s.execution_count > 0 {
                    s.total_time_ms / s.execution_count
                } else {
                    0
                },
            })
            .collect()
    }
}

impl Default for PreparedManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Execute result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecuteResult {
    pub rows_affected: u64,
    pub portal_suspended: bool,
}

/// Statement statistics
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StatementStats {
    pub name: String,
    pub sql: String,
    pub execution_count: u64,
    pub avg_time_ms: u64,
}

fn format_sql_literal(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => "NULL".to_string(),
        serde_json::Value::Bool(b) => {
            if *b {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => format!("'{}'", s.replace('\'', "''")),
        other => format!("'{}'", other.to_string().replace('\'', "''")),
    }
}

fn substitute_parameters(sql: &str, params: &[serde_json::Value]) -> Result<String, String> {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.char_indices().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut prev_char: Option<char> = None;

    while let Some((idx, ch)) = chars.next() {
        if in_single {
            out.push(ch);
            if ch == '\'' {
                if let Some(&(_, '\'')) = chars.peek() {
                    out.push('\'');
                    chars.next();
                } else {
                    in_single = false;
                }
            }
            prev_char = Some(ch);
            continue;
        }
        if in_double {
            out.push(ch);
            if ch == '"' {
                if let Some(&(_, '"')) = chars.peek() {
                    out.push('"');
                    chars.next();
                } else {
                    in_double = false;
                }
            }
            prev_char = Some(ch);
            continue;
        }

        match ch {
            '\'' => {
                in_single = true;
                out.push(ch);
                prev_char = Some(ch);
            }
            '"' => {
                in_double = true;
                out.push(ch);
                prev_char = Some(ch);
            }
            '$' => {
                let prev_ok = prev_char
                    .map(|c| !c.is_ascii_alphanumeric() && c != '_' && c != '$')
                    .unwrap_or(true);
                if prev_ok {
                    let digit_start = idx + 1;
                    let mut digit_end = digit_start;
                    for (j, c) in sql[digit_start..].char_indices() {
                        if c.is_ascii_digit() {
                            digit_end = digit_start + j + c.len_utf8();
                        } else {
                            break;
                        }
                    }

                    let next_ok = digit_end == sql.len()
                        || sql[digit_end..]
                            .chars()
                            .next()
                            .map(|c| !c.is_ascii_alphanumeric() && c != '_' && c != '$')
                            .unwrap_or(true);

                    if digit_end > digit_start && next_ok {
                        let param_num: usize = sql[digit_start..digit_end]
                            .parse()
                            .map_err(|_| format!("Invalid parameter index: ${}", &sql[digit_start..digit_end]))?;
                        if param_num == 0 || param_num > params.len() {
                            return Err(format!("Parameter ${} out of range", param_num));
                        }
                        out.push_str(&format_sql_literal(&params[param_num - 1]));
                        while let Some(&(j, _)) = chars.peek() {
                            if j < digit_end {
                                chars.next();
                            } else {
                                break;
                            }
                        }
                        prev_char = Some(' ');
                        continue;
                    }
                }
                out.push(ch);
                prev_char = Some(ch);
            }
            _ => {
                out.push(ch);
                prev_char = Some(ch);
            }
        }
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use serde_json::json;

    #[test]
    fn test_substitute_parameters_safe_and_no_prefix_collision() {
        let params: Vec<serde_json::Value> = (1..=10)
            .map(|i| {
                if i == 1 {
                    json!("a'$2")
                } else if i == 10 {
                    json!(100)
                } else {
                    json!(i)
                }
            })
            .collect();

        let sql = "SELECT '$1' AS lit, $1 AS p1, $10 AS p10, $2 AS p2, $3 AS p3";
        let rendered = substitute_parameters(sql, &params).unwrap();
        assert_eq!(
            rendered,
            "SELECT '$1' AS lit, 'a''$2' AS p1, 100 AS p10, 2 AS p2, 3 AS p3"
        );
    }

    #[tokio::test]
    async fn test_execute_with_engine_parameterized_select() {
        let engine = crate::engine::MiracleEngine::new().await.unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["alice", "o'brien", "charlie"])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("prep_users", Arc::new(table))
            .unwrap();

        let mgr = PreparedManager::new();
        mgr.prepare(
            "find_user",
            "SELECT id, name FROM prep_users WHERE id >= $1 AND name = $2",
            vec!["int4".to_string(), "text".to_string()],
        )
        .await
        .unwrap();

        let portal = mgr
            .bind(BoundParameters {
                statement_name: "find_user".to_string(),
                portal_name: Some("p1".to_string()),
                parameters: vec![json!(2), json!("o'brien")],
                result_formats: vec![],
            })
            .await
            .unwrap();

        let (result, batches) = mgr.execute_with_engine(&portal, None, &engine).await.unwrap();
        assert_eq!(result.rows_affected, 1);
        assert!(!result.portal_suspended);
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);

        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ids.value(0), 2);
        assert_eq!(names.value(0), "o'brien");

        let stmt = mgr.get("find_user").await.unwrap();
        assert_eq!(stmt.execution_count, 1);

        let portals = mgr.portals.read().await;
        let stored_portal = portals.get("p1").unwrap();
        assert_eq!(stored_portal.rows_returned, 1);
        assert!(stored_portal.completed);
    }
}
