//! Constraint Module - Database constraints management

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::RwLock;

/// Constraint type
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ConstraintType {
    PrimaryKey {
        columns: Vec<String>,
    },
    Unique {
        columns: Vec<String>,
    },
    ForeignKey {
        columns: Vec<String>,
        ref_table: String,
        ref_columns: Vec<String>,
        on_delete: ReferentialAction,
        on_update: ReferentialAction,
    },
    Check {
        expression: String,
    },
    NotNull {
        column: String,
    },
    Default {
        column: String,
        value: serde_json::Value,
    },
    Exclusion {
        elements: Vec<ExclusionElement>,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum ReferentialAction {
    NoAction,
    Restrict,
    Cascade,
    SetNull,
    SetDefault,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExclusionElement {
    pub column: String,
    pub operator: String,
}

/// Constraint definition
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Constraint {
    pub name: String,
    pub table: String,
    pub constraint_type: ConstraintType,
    pub deferrable: bool,
    pub initially_deferred: bool,
    pub validated: bool,
    pub created_at: i64,
}

impl Constraint {
    pub fn primary_key(name: &str, table: &str, columns: Vec<String>) -> Self {
        Self {
            name: name.to_string(),
            table: table.to_string(),
            constraint_type: ConstraintType::PrimaryKey { columns },
            deferrable: false,
            initially_deferred: false,
            validated: true,
            created_at: chrono::Utc::now().timestamp(),
        }
    }

    pub fn unique(name: &str, table: &str, columns: Vec<String>) -> Self {
        Self {
            name: name.to_string(),
            table: table.to_string(),
            constraint_type: ConstraintType::Unique { columns },
            deferrable: false,
            initially_deferred: false,
            validated: true,
            created_at: chrono::Utc::now().timestamp(),
        }
    }

    pub fn foreign_key(
        name: &str,
        table: &str,
        columns: Vec<String>,
        ref_table: &str,
        ref_columns: Vec<String>,
    ) -> Self {
        Self {
            name: name.to_string(),
            table: table.to_string(),
            constraint_type: ConstraintType::ForeignKey {
                columns,
                ref_table: ref_table.to_string(),
                ref_columns,
                on_delete: ReferentialAction::NoAction,
                on_update: ReferentialAction::NoAction,
            },
            deferrable: false,
            initially_deferred: false,
            validated: true,
            created_at: chrono::Utc::now().timestamp(),
        }
    }

    pub fn check(name: &str, table: &str, expression: &str) -> Self {
        Self {
            name: name.to_string(),
            table: table.to_string(),
            constraint_type: ConstraintType::Check {
                expression: expression.to_string(),
            },
            deferrable: false,
            initially_deferred: false,
            validated: true,
            created_at: chrono::Utc::now().timestamp(),
        }
    }

    pub fn not_null(table: &str, column: &str) -> Self {
        Self {
            name: format!("{}_nn", column),
            table: table.to_string(),
            constraint_type: ConstraintType::NotNull {
                column: column.to_string(),
            },
            deferrable: false,
            initially_deferred: false,
            validated: true,
            created_at: chrono::Utc::now().timestamp(),
        }
    }
}

/// Constraint violation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConstraintViolation {
    pub constraint_name: String,
    pub table: String,
    pub message: String,
    pub row_data: Option<serde_json::Value>,
}

/// Constraint manager
pub struct ConstraintManager {
    constraints: RwLock<HashMap<String, Vec<Constraint>>>,
}

impl ConstraintManager {
    pub fn new() -> Self {
        Self {
            constraints: RwLock::new(HashMap::new()),
        }
    }

    /// Add a constraint
    pub async fn add(&self, constraint: Constraint) -> Result<(), String> {
        let mut constraints = self.constraints.write().await;
        let table_constraints = constraints
            .entry(constraint.table.clone())
            .or_insert_with(Vec::new);

        // Check for duplicate name
        if table_constraints.iter().any(|c| c.name == constraint.name) {
            return Err(format!("Constraint {} already exists", constraint.name));
        }

        table_constraints.push(constraint);
        Ok(())
    }

    /// Remove a constraint
    pub async fn remove(&self, table: &str, name: &str) -> Result<(), String> {
        let mut constraints = self.constraints.write().await;
        let table_constraints = constraints
            .get_mut(table)
            .ok_or_else(|| format!("No constraints for table {}", table))?;

        let pos = table_constraints
            .iter()
            .position(|c| c.name == name)
            .ok_or_else(|| format!("Constraint {} not found", name))?;

        table_constraints.remove(pos);
        Ok(())
    }

    /// Get constraints for table
    pub async fn get_table_constraints(&self, table: &str) -> Vec<Constraint> {
        let constraints = self.constraints.read().await;
        constraints.get(table).cloned().unwrap_or_default()
    }

    /// Validate row against constraints
    pub async fn validate(&self, table: &str, row: &serde_json::Value) -> Vec<ConstraintViolation> {
        let constraints = self.constraints.read().await;
        let mut violations = Vec::new();

        if let Some(table_constraints) = constraints.get(table) {
            for constraint in table_constraints {
                if let Some(violation) = self.check_constraint(constraint, row) {
                    violations.push(violation);
                }
            }
        }

        violations
    }

    fn check_constraint(
        &self,
        constraint: &Constraint,
        row: &serde_json::Value,
    ) -> Option<ConstraintViolation> {
        match &constraint.constraint_type {
            ConstraintType::NotNull { column } => {
                if row.get(column).map(|v| v.is_null()).unwrap_or(true) {
                    return Some(ConstraintViolation {
                        constraint_name: constraint.name.clone(),
                        table: constraint.table.clone(),
                        message: format!("Column {} cannot be null", column),
                        row_data: Some(row.clone()),
                    });
                }
            }
            ConstraintType::Check { expression } => {
                if !eval_check_expr(expression, row) {
                    return Some(ConstraintViolation {
                        constraint_name: constraint.name.clone(),
                        table: constraint.table.clone(),
                        message: format!("Check constraint failed: {}", expression),
                        row_data: Some(row.clone()),
                    });
                }
            }
            _ => {}
        }
        None
    }

    /// Validate row against all table constraints, including PrimaryKey, Unique,
    /// and ForeignKey checks queried against `engine`.
    pub async fn validate_with_engine(
        &self,
        table: &str,
        row: &serde_json::Value,
        engine: &crate::engine::MiracleEngine,
    ) -> Vec<ConstraintViolation> {
        let table_constraints = {
            let constraints = self.constraints.read().await;
            constraints.get(table).cloned().unwrap_or_default()
        };

        let mut violations = Vec::new();
        for constraint in &table_constraints {
            if let Some(violation) = self.check_constraint(constraint, row) {
                violations.push(violation);
                continue;
            }

            match &constraint.constraint_type {
                ConstraintType::PrimaryKey { columns } => {
                    if columns.is_empty() {
                        violations.push(ConstraintViolation {
                            constraint_name: constraint.name.clone(),
                            table: constraint.table.clone(),
                            message: "Primary key constraint has no columns".to_string(),
                            row_data: Some(row.clone()),
                        });
                        continue;
                    }
                    if let Some(missing_col) = columns
                        .iter()
                        .find(|c| row.get(c.as_str()).map(|v| v.is_null()).unwrap_or(true))
                    {
                        violations.push(ConstraintViolation {
                            constraint_name: constraint.name.clone(),
                            table: constraint.table.clone(),
                            message: format!(
                                "Primary key column {} cannot be null",
                                missing_col
                            ),
                            row_data: Some(row.clone()),
                        });
                        continue;
                    }
                    match row_exists(engine, table, columns, columns, row).await {
                        Ok(true) => violations.push(ConstraintViolation {
                            constraint_name: constraint.name.clone(),
                            table: constraint.table.clone(),
                            message: format!(
                                "Duplicate primary key value(s) for columns ({})",
                                columns.join(", ")
                            ),
                            row_data: Some(row.clone()),
                        }),
                        Ok(false) => {}
                        Err(e) => violations.push(ConstraintViolation {
                            constraint_name: constraint.name.clone(),
                            table: constraint.table.clone(),
                            message: format!("Failed to validate primary key: {}", e),
                            row_data: Some(row.clone()),
                        }),
                    }
                }
                ConstraintType::Unique { columns } => {
                    if columns.is_empty() {
                        continue;
                    }
                    // SQL semantics: rows with any NULL in a UNIQUE key do not conflict.
                    if columns
                        .iter()
                        .any(|c| row.get(c.as_str()).map(|v| v.is_null()).unwrap_or(true))
                    {
                        continue;
                    }
                    match row_exists(engine, table, columns, columns, row).await {
                        Ok(true) => violations.push(ConstraintViolation {
                            constraint_name: constraint.name.clone(),
                            table: constraint.table.clone(),
                            message: format!(
                                "Duplicate unique value(s) for columns ({})",
                                columns.join(", ")
                            ),
                            row_data: Some(row.clone()),
                        }),
                        Ok(false) => {}
                        Err(e) => violations.push(ConstraintViolation {
                            constraint_name: constraint.name.clone(),
                            table: constraint.table.clone(),
                            message: format!("Failed to validate unique constraint: {}", e),
                            row_data: Some(row.clone()),
                        }),
                    }
                }
                ConstraintType::ForeignKey {
                    columns,
                    ref_table,
                    ref_columns,
                    ..
                } => {
                    if columns.is_empty() || columns.len() != ref_columns.len() {
                        violations.push(ConstraintViolation {
                            constraint_name: constraint.name.clone(),
                            table: constraint.table.clone(),
                            message: format!(
                                "Foreign key column count mismatch for reference table {}",
                                ref_table
                            ),
                            row_data: Some(row.clone()),
                        });
                        continue;
                    }
                    // SQL semantics: NULL FK values bypass the referential check.
                    if columns
                        .iter()
                        .any(|c| row.get(c.as_str()).map(|v| v.is_null()).unwrap_or(true))
                    {
                        continue;
                    }
                    match row_exists(engine, ref_table, ref_columns, columns, row).await {
                        Ok(true) => {}
                        Ok(false) => violations.push(ConstraintViolation {
                            constraint_name: constraint.name.clone(),
                            table: constraint.table.clone(),
                            message: format!(
                                "Foreign key violation: referenced row not found in {} ({})",
                                ref_table,
                                ref_columns.join(", ")
                            ),
                            row_data: Some(row.clone()),
                        }),
                        Err(e) => violations.push(ConstraintViolation {
                            constraint_name: constraint.name.clone(),
                            table: constraint.table.clone(),
                            message: format!("Failed to validate foreign key: {}", e),
                            row_data: Some(row.clone()),
                        }),
                    }
                }
                _ => {}
            }
        }

        violations
    }

    /// Get constraint by name
    pub async fn get(&self, table: &str, name: &str) -> Option<Constraint> {
        let constraints = self.constraints.read().await;
        constraints
            .get(table)?
            .iter()
            .find(|c| c.name == name)
            .cloned()
    }

    /// List all constraints
    pub async fn list_all(&self) -> Vec<Constraint> {
        let constraints = self.constraints.read().await;
        constraints.values().flat_map(|v| v.clone()).collect()
    }
}

impl Default for ConstraintManager {
    fn default() -> Self {
        Self::new()
    }
}

fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn sql_literal(value: &serde_json::Value) -> String {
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

async fn row_exists(
    engine: &crate::engine::MiracleEngine,
    target_table: &str,
    target_columns: &[String],
    source_columns: &[String],
    row: &serde_json::Value,
) -> Result<bool, String> {
    let mut predicates = Vec::with_capacity(target_columns.len());
    for (target_col, source_col) in target_columns.iter().zip(source_columns.iter()) {
        let val = row
            .get(source_col.as_str())
            .ok_or_else(|| format!("Missing column {} in row", source_col))?;
        predicates.push(format!("{} = {}", quote_ident(target_col), sql_literal(val)));
    }
    let sql = format!(
        "SELECT 1 FROM {} WHERE {} LIMIT 1",
        quote_ident(target_table),
        predicates.join(" AND ")
    );
    let df = engine.query(&sql).await.map_err(|e| e.to_string())?;
    let batches = df.collect().await.map_err(|e| e.to_string())?;
    Ok(batches.iter().any(|b| b.num_rows() > 0))
}

fn eval_check_expr(expr: &str, row: &serde_json::Value) -> bool {
    let expr = strip_outer_parens(expr.trim());
    if expr.is_empty() {
        return false;
    }

    let or_parts = split_top_level_keyword(expr, "OR");
    if or_parts.len() > 1 {
        return or_parts.iter().any(|part| eval_check_expr(part, row));
    }

    let and_parts = split_top_level_keyword(expr, "AND");
    if and_parts.len() > 1 {
        return and_parts.iter().all(|part| eval_check_expr(part, row));
    }

    eval_check_atom(expr, row)
}

fn strip_outer_parens(mut s: &str) -> &str {
    loop {
        let trimmed = s.trim();
        if !(trimmed.starts_with('(') && trimmed.ends_with(')')) {
            return trimmed;
        }
        let mut depth = 0usize;
        let mut in_quote: Option<char> = None;
        let mut escaped = false;
        let mut wraps_all = true;
        let len = trimmed.len();
        for (idx, ch) in trimmed.char_indices() {
            if let Some(q) = in_quote {
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == q {
                    in_quote = None;
                }
                continue;
            }
            match ch {
                '\'' | '"' => in_quote = Some(ch),
                '(' => depth += 1,
                ')' => {
                    if depth == 0 {
                        wraps_all = false;
                        break;
                    }
                    depth -= 1;
                    if depth == 0 && idx + ch.len_utf8() < len {
                        wraps_all = false;
                        break;
                    }
                }
                _ => {}
            }
        }
        if wraps_all && depth == 0 {
            s = &trimmed[1..len - 1];
        } else {
            return trimmed;
        }
    }
}

fn split_top_level_keyword<'a>(expr: &'a str, keyword: &str) -> Vec<&'a str> {
    let bytes = expr.as_bytes();
    let kw_len = keyword.len();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut in_quote: Option<char> = None;

    while i < bytes.len() {
        let ch = expr[i..].chars().next().unwrap();
        let ch_len = ch.len_utf8();

        if let Some(q) = in_quote {
            if ch == '\\' {
                i += ch_len;
                if i < bytes.len() {
                    let next = expr[i..].chars().next().unwrap();
                    i += next.len_utf8();
                }
                continue;
            }
            if ch == q {
                if bytes.get(i + ch_len) == Some(&(q as u8)) {
                    i += ch_len * 2;
                    continue;
                }
                in_quote = None;
            }
            i += ch_len;
            continue;
        }

        match ch {
            '\'' | '"' => {
                in_quote = Some(ch);
                i += ch_len;
                continue;
            }
            '(' => {
                depth += 1;
                i += ch_len;
                continue;
            }
            ')' => {
                depth = depth.saturating_sub(1);
                i += ch_len;
                continue;
            }
            _ => {}
        }

        if depth == 0 && i + kw_len <= bytes.len() {
            if let Some(candidate) = expr.get(i..i + kw_len) {
                if candidate.eq_ignore_ascii_case(keyword) {
                    let left_ok =
                        i == 0 || matches!(bytes[i - 1], b' ' | b'\t' | b'\n' | b'\r' | b')');
                    let right_ok = i + kw_len == bytes.len()
                        || matches!(bytes[i + kw_len], b' ' | b'\t' | b'\n' | b'\r' | b'(');
                    if left_ok && right_ok {
                        parts.push(expr[start..i].trim());
                        i += kw_len;
                        start = i;
                        continue;
                    }
                }
            }
        }

        i += ch_len;
    }

    parts.push(expr[start..].trim());
    parts
}

fn eval_check_atom(expr: &str, row: &serde_json::Value) -> bool {
    let trimmed = expr.trim();
    if let Some((col, expect_null)) = parse_is_null(trimmed) {
        let is_null = row.get(col).map(|v| v.is_null()).unwrap_or(true);
        return if expect_null { is_null } else { !is_null };
    }

    let Some((col, op, lit_str)) = parse_comparison(trimmed) else {
        return false;
    };
    let Some(rhs) = parse_literal(lit_str) else {
        return false;
    };
    let lhs = row.get(col).unwrap_or(&serde_json::Value::Null);
    compare_values(lhs, op, &rhs)
}

fn parse_is_null(expr: &str) -> Option<(&str, bool)> {
    fn pop_word(s: &str) -> Option<(&str, &str)> {
        let s = s.trim_end();
        if s.is_empty() {
            return None;
        }
        let start = s
            .rfind(|c: char| c.is_ascii_whitespace())
            .map(|i| i + 1)
            .unwrap_or(0);
        Some((&s[..start], &s[start..]))
    }

    let (rest, w1) = pop_word(expr.trim())?;
    if !w1.eq_ignore_ascii_case("NULL") {
        return None;
    }
    let (rest, w2) = pop_word(rest)?;
    if w2.eq_ignore_ascii_case("IS") {
        let col = rest.trim();
        return (!col.is_empty()).then_some((col, true));
    }
    if w2.eq_ignore_ascii_case("NOT") {
        let (rest, w3) = pop_word(rest)?;
        if w3.eq_ignore_ascii_case("IS") {
            let col = rest.trim();
            return (!col.is_empty()).then_some((col, false));
        }
    }
    None
}

fn parse_comparison(expr: &str) -> Option<(&str, &str, &str)> {
    let bytes = expr.as_bytes();
    let mut in_quote: Option<char> = None;
    let mut i = 0usize;

    while i < bytes.len() {
        let ch = expr[i..].chars().next().unwrap();
        let ch_len = ch.len_utf8();

        if let Some(q) = in_quote {
            if ch == '\\' {
                i += ch_len;
                if i < bytes.len() {
                    let next = expr[i..].chars().next().unwrap();
                    i += next.len_utf8();
                }
                continue;
            }
            if ch == q {
                if bytes.get(i + ch_len) == Some(&(q as u8)) {
                    i += ch_len * 2;
                    continue;
                }
                in_quote = None;
            }
            i += ch_len;
            continue;
        }

        if ch == '\'' || ch == '"' {
            in_quote = Some(ch);
            i += ch_len;
            continue;
        }

        if let Some(two) = expr.get(i..i + 2) {
            if matches!(two, "==" | "!=" | "<>" | "<=" | ">=") {
                let col = expr[..i].trim();
                let lit = expr[i + 2..].trim();
                if !col.is_empty() && !lit.is_empty() {
                    return Some((col, two, lit));
                }
                return None;
            }
        }

        if matches!(ch, '=' | '<' | '>') {
            let col = expr[..i].trim();
            let lit = expr[i + ch_len..].trim();
            if !col.is_empty() && !lit.is_empty() {
                return Some((col, &expr[i..i + ch_len], lit));
            }
            return None;
        }

        i += ch_len;
    }

    None
}

fn parse_literal(raw: &str) -> Option<serde_json::Value> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
        || (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
    {
        let quote = s.chars().next().unwrap();
        let inner = &s[1..s.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\\' {
                if let Some(next) = chars.next() {
                    out.push(next);
                } else {
                    out.push('\\');
                }
            } else if c == quote && chars.peek() == Some(&quote) {
                chars.next();
                out.push(quote);
            } else {
                out.push(c);
            }
        }
        return Some(serde_json::Value::String(out));
    }

    if s.eq_ignore_ascii_case("true") {
        return Some(serde_json::Value::Bool(true));
    }
    if s.eq_ignore_ascii_case("false") {
        return Some(serde_json::Value::Bool(false));
    }
    if s.eq_ignore_ascii_case("null") {
        return Some(serde_json::Value::Null);
    }

    if let Ok(n) = s.parse::<i64>() {
        return Some(serde_json::Value::from(n));
    }
    if let Ok(f) = s.parse::<f64>() {
        if f.is_finite() {
            return serde_json::Number::from_f64(f).map(serde_json::Value::Number);
        }
    }

    None
}

fn compare_values(lhs: &serde_json::Value, op: &str, rhs: &serde_json::Value) -> bool {
    if let (Some(a), Some(b)) = (lhs.as_f64(), rhs.as_f64()) {
        return match op {
            "=" | "==" => a == b,
            "!=" | "<>" => a != b,
            "<" => a < b,
            "<=" => a <= b,
            ">" => a > b,
            ">=" => a >= b,
            _ => false,
        };
    }

    match (lhs, rhs) {
        (serde_json::Value::Bool(a), serde_json::Value::Bool(b)) => match op {
            "=" | "==" => a == b,
            "!=" | "<>" => a != b,
            "<" => a < b,
            "<=" => a <= b,
            ">" => a > b,
            ">=" => a >= b,
            _ => false,
        },
        (serde_json::Value::String(a), serde_json::Value::String(b)) => match op {
            "=" | "==" => a == b,
            "!=" | "<>" => a != b,
            "<" => a < b,
            "<=" => a <= b,
            ">" => a > b,
            ">=" => a >= b,
            _ => false,
        },
        (serde_json::Value::Null, serde_json::Value::Null) => matches!(op, "=" | "=="),
        (serde_json::Value::Null, _) | (_, serde_json::Value::Null) => matches!(op, "!=" | "<>"),
        _ => matches!(op, "!=" | "<>"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use serde_json::json;
    use std::sync::Arc;

    #[tokio::test]
    async fn test_not_null_constraint() {
        let mgr = ConstraintManager::new();
        mgr.add(Constraint::not_null("users", "email"))
            .await
            .unwrap();

        let bad_missing = json!({"name": "Alice"});
        let bad_null = json!({"email": null});
        let good = json!({"email": "alice@example.com"});

        assert_eq!(mgr.validate("users", &bad_missing).await.len(), 1);
        assert_eq!(mgr.validate("users", &bad_null).await.len(), 1);
        assert!(mgr.validate("users", &good).await.is_empty());
    }

    #[tokio::test]
    async fn test_check_constraints() {
        let mgr = ConstraintManager::new();
        mgr.add(Constraint::check(
            "chk_adult_active",
            "users",
            "age >= 18 AND status != 'banned'",
        ))
        .await
        .unwrap();
        mgr.add(Constraint::check(
            "chk_email_present",
            "users",
            "email IS NOT NULL",
        ))
        .await
        .unwrap();

        let valid = json!({"age": 25, "status": "active", "email": "a@example.com"});
        assert!(mgr.validate("users", &valid).await.is_empty());

        let underage = json!({"age": 16, "status": "active", "email": "a@example.com"});
        let v_underage = mgr.validate("users", &underage).await;
        assert_eq!(v_underage.len(), 1);
        assert_eq!(v_underage[0].constraint_name, "chk_adult_active");

        let banned = json!({"age": 30, "status": "banned", "email": "a@example.com"});
        let v_banned = mgr.validate("users", &banned).await;
        assert_eq!(v_banned.len(), 1);
        assert_eq!(v_banned[0].constraint_name, "chk_adult_active");

        let missing_email = json!({"age": 30, "status": "active", "email": null});
        let v_email = mgr.validate("users", &missing_email).await;
        assert_eq!(v_email.len(), 1);
        assert_eq!(v_email[0].constraint_name, "chk_email_present");
    }

    #[tokio::test]
    async fn test_check_or_and_literals() {
        let mgr = ConstraintManager::new();
        mgr.add(Constraint::check(
            "chk_role_or_admin",
            "accounts",
            "role == 'admin' OR active = true AND score > 10",
        ))
        .await
        .unwrap();

        assert!(mgr
            .validate(
                "accounts",
                &json!({"role": "admin", "active": false, "score": 0})
            )
            .await
            .is_empty());
        assert!(mgr
            .validate(
                "accounts",
                &json!({"role": "member", "active": true, "score": 15})
            )
            .await
            .is_empty());
        assert_eq!(
            mgr.validate(
                "accounts",
                &json!({"role": "member", "active": true, "score": 5})
            )
            .await
            .len(),
            1
        );
    }

    #[tokio::test]
    async fn test_validate_with_engine_pk_unique_fk() {
        let engine = crate::engine::MiracleEngine::new().await.unwrap();

        let users_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8, false),
        ]));
        let users_batch = RecordBatch::try_new(
            users_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![
                    "alice@example.com",
                    "bob@example.com",
                ])),
            ],
        )
        .unwrap();
        let users_table = MemTable::try_new(users_schema, vec![vec![users_batch]]).unwrap();
        engine
            .ctx
            .register_table("users", Arc::new(users_table))
            .unwrap();

        let orders_schema = Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("user_id", DataType::Int64, false),
        ]));
        let orders_batch = RecordBatch::try_new(
            orders_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![100])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        let orders_table = MemTable::try_new(orders_schema, vec![vec![orders_batch]]).unwrap();
        engine
            .ctx
            .register_table("orders", Arc::new(orders_table))
            .unwrap();

        let mgr = ConstraintManager::new();
        mgr.add(Constraint::primary_key(
            "users_pk",
            "users",
            vec!["id".to_string()],
        ))
        .await
        .unwrap();
        mgr.add(Constraint::unique(
            "users_email_uq",
            "users",
            vec!["email".to_string()],
        ))
        .await
        .unwrap();
        mgr.add(Constraint::foreign_key(
            "orders_user_fk",
            "orders",
            vec!["user_id".to_string()],
            "users",
            vec!["id".to_string()],
        ))
        .await
        .unwrap();

        // Duplicate primary key and duplicate unique email
        let dup_user = json!({"id": 1, "email": "alice@example.com"});
        let user_violations = mgr.validate_with_engine("users", &dup_user, &engine).await;
        assert_eq!(user_violations.len(), 2);

        // Fresh user passes PK & Unique
        let fresh_user = json!({"id": 3, "email": "carol@example.com"});
        assert!(mgr
            .validate_with_engine("users", &fresh_user, &engine)
            .await
            .is_empty());

        // Null PK fails
        let null_pk_user = json!({"id": null, "email": "new@example.com"});
        let null_pk_violations = mgr
            .validate_with_engine("users", &null_pk_user, &engine)
            .await;
        assert_eq!(null_pk_violations.len(), 1);
        assert_eq!(null_pk_violations[0].constraint_name, "users_pk");

        // Valid FK passes
        let valid_order = json!({"order_id": 101, "user_id": 2});
        assert!(mgr
            .validate_with_engine("orders", &valid_order, &engine)
            .await
            .is_empty());

        // Invalid FK fails
        let bad_order = json!({"order_id": 102, "user_id": 999});
        let fk_violations = mgr
            .validate_with_engine("orders", &bad_order, &engine)
            .await;
        assert_eq!(fk_violations.len(), 1);
        assert_eq!(fk_violations[0].constraint_name, "orders_user_fk");
    }
}
