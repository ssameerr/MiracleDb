//! Domain Module - Custom domain types with constraints

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::RwLock;

/// Domain definition
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Domain {
    pub name: String,
    pub schema: String,
    pub base_type: String,
    pub default_value: Option<String>,
    pub not_null: bool,
    pub constraints: Vec<DomainConstraint>,
    pub owner: String,
    pub created_at: i64,
}

/// Domain constraint
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DomainConstraint {
    pub name: String,
    pub check_expression: String,
    pub validated: bool,
}

impl Domain {
    pub fn new(schema: &str, name: &str, base_type: &str) -> Self {
        Self {
            name: name.to_string(),
            schema: schema.to_string(),
            base_type: base_type.to_string(),
            default_value: None,
            not_null: false,
            constraints: vec![],
            owner: "postgres".to_string(),
            created_at: chrono::Utc::now().timestamp(),
        }
    }

    pub fn with_default(mut self, default: &str) -> Self {
        self.default_value = Some(default.to_string());
        self
    }

    pub fn with_not_null(mut self) -> Self {
        self.not_null = true;
        self
    }

    pub fn add_constraint(mut self, name: &str, expression: &str) -> Self {
        self.constraints.push(DomainConstraint {
            name: name.to_string(),
            check_expression: expression.to_string(),
            validated: true,
        });
        self
    }

    pub fn full_name(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }

    /// Validate a value against domain constraints
    pub fn validate(&self, value: &serde_json::Value) -> Vec<String> {
        let mut errors = Vec::new();

        if self.not_null && value.is_null() {
            errors.push(format!("Domain {} does not allow NULL", self.name));
        }

        for constraint in &self.constraints {
            if matches!(
                eval_check_expression(&constraint.check_expression, value),
                Some(false)
            ) {
                errors.push(format!("Constraint {} violated", constraint.name));
            }
        }

        errors
    }
}

/// Evaluate a simple SQL domain CHECK expression referencing `VALUE`.
/// Supports case-insensitive `AND`/`OR`, `VALUE IS [NOT] NULL`, and
/// `VALUE <op> <literal>` comparisons (`=`, `==`, `!=`, `<>`, `<=`, `>=`, `<`, `>`).
/// Returns `None` for SQL UNKNOWN (e.g., comparing `NULL` with a non-null literal).
fn eval_check_expression(expr: &str, value: &serde_json::Value) -> Option<bool> {
    let trimmed = strip_outer_parens(expr.trim());
    if trimmed.is_empty() {
        return Some(true);
    }

    let or_parts = split_top_level_keyword(trimmed, "OR");
    if or_parts.len() > 1 {
        let mut saw_unknown = false;
        for part in or_parts {
            match eval_check_expression(part, value) {
                Some(true) => return Some(true),
                Some(false) => {}
                None => saw_unknown = true,
            }
        }
        return if saw_unknown { None } else { Some(false) };
    }

    let and_parts = split_top_level_keyword(trimmed, "AND");
    if and_parts.len() > 1 {
        let mut saw_unknown = false;
        for part in and_parts {
            match eval_check_expression(part, value) {
                Some(false) => return Some(false),
                Some(true) => {}
                None => saw_unknown = true,
            }
        }
        return if saw_unknown { None } else { Some(true) };
    }

    eval_atom(trimmed, value)
}

fn strip_outer_parens(mut s: &str) -> &str {
    loop {
        s = s.trim();
        if !(s.starts_with('(') && s.ends_with(')')) {
            return s;
        }
        let mut depth = 0usize;
        let mut in_single = false;
        let mut in_double = false;
        let mut wraps_all = true;
        let mut chars = s.char_indices().peekable();
        while let Some((idx, ch)) = chars.next() {
            if in_single {
                if ch == '\'' {
                    if let Some(&(_, '\'')) = chars.peek() {
                        chars.next();
                    } else {
                        in_single = false;
                    }
                }
            } else if in_double {
                if ch == '\\' {
                    chars.next();
                } else if ch == '"' {
                    in_double = false;
                }
            } else {
                match ch {
                    '\'' => in_single = true,
                    '"' => in_double = true,
                    '(' => depth += 1,
                    ')' => {
                        depth = depth.saturating_sub(1);
                        if depth == 0 && idx + ch.len_utf8() < s.len() {
                            wraps_all = false;
                            break;
                        }
                    }
                    _ => {}
                }
            }
        }
        if wraps_all && depth == 0 {
            s = &s[1..s.len() - 1];
        } else {
            return s;
        }
    }
}

fn split_top_level_keyword<'a>(expr: &'a str, keyword: &str) -> Vec<&'a str> {
    let mut parts = Vec::new();
    let kw_len = keyword.len();
    let mut last = 0usize;
    let mut depth = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = expr.char_indices().peekable();

    while let Some((i, ch)) = chars.next() {
        if in_single {
            if ch == '\'' {
                if let Some(&(_, '\'')) = chars.peek() {
                    chars.next();
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            if ch == '\\' {
                chars.next();
            } else if ch == '"' {
                in_double = false;
            }
            continue;
        }

        match ch {
            '\'' => in_single = true,
            '"' => in_double = true,
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ if depth == 0 => {
                let after = i + kw_len;
                if after <= expr.len()
                    && expr.is_char_boundary(after)
                    && expr[i..after].eq_ignore_ascii_case(keyword)
                {
                    let prev_ok = i == 0
                        || expr[..i]
                            .chars()
                            .next_back()
                            .map(|c| !c.is_ascii_alphanumeric() && c != '_')
                            .unwrap_or(true);
                    let next_ok = after == expr.len()
                        || expr[after..]
                            .chars()
                            .next()
                            .map(|c| !c.is_ascii_alphanumeric() && c != '_')
                            .unwrap_or(true);
                    if prev_ok && next_ok {
                        parts.push(expr[last..i].trim());
                        last = after;
                        while let Some(&(j, _)) = chars.peek() {
                            if j < after {
                                chars.next();
                            } else {
                                break;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }

    parts.push(expr[last..].trim());
    parts
}

fn eval_atom(expr: &str, value: &serde_json::Value) -> Option<bool> {
    let s = strip_outer_parens(expr.trim());
    if s.len() < 5 || !s.is_char_boundary(5) || !s[..5].eq_ignore_ascii_case("VALUE") {
        return Some(false);
    }
    if s.len() > 5 {
        let next = s[5..].chars().next().unwrap();
        if next.is_ascii_alphanumeric() || next == '_' {
            return Some(false);
        }
    }

    let rest = s[5..].trim();
    let tokens: Vec<&str> = rest.split_ascii_whitespace().collect();
    if tokens.len() == 2
        && tokens[0].eq_ignore_ascii_case("IS")
        && tokens[1].eq_ignore_ascii_case("NULL")
    {
        return Some(value.is_null());
    }
    if tokens.len() == 3
        && tokens[0].eq_ignore_ascii_case("IS")
        && tokens[1].eq_ignore_ascii_case("NOT")
        && tokens[2].eq_ignore_ascii_case("NULL")
    {
        return Some(!value.is_null());
    }

    for op in ["==", "!=", "<>", "<=", ">=", "=", "<", ">"] {
        if let Some(rhs_raw) = rest.strip_prefix(op) {
            let rhs = parse_literal(rhs_raw.trim())?;
            return compare_json_values(value, &rhs, op);
        }
    }

    Some(false)
}

fn parse_literal(raw: &str) -> Option<serde_json::Value> {
    if raw.len() >= 2 && raw.starts_with('\'') && raw.ends_with('\'') {
        let inner = &raw[1..raw.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars().peekable();
        while let Some(ch) = chars.next() {
            if ch == '\'' {
                if let Some(&'\'') = chars.peek() {
                    chars.next();
                    out.push('\'');
                } else {
                    return None;
                }
            } else {
                out.push(ch);
            }
        }
        return Some(serde_json::Value::String(out));
    }

    if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
        let inner = &raw[1..raw.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(ch) = chars.next() {
            if ch == '\\' {
                out.push(chars.next()?);
            } else if ch == '"' {
                return None;
            } else {
                out.push(ch);
            }
        }
        return Some(serde_json::Value::String(out));
    }

    if raw.eq_ignore_ascii_case("null") {
        return Some(serde_json::Value::Null);
    }
    if raw.eq_ignore_ascii_case("true") {
        return Some(serde_json::Value::Bool(true));
    }
    if raw.eq_ignore_ascii_case("false") {
        return Some(serde_json::Value::Bool(false));
    }
    if let Ok(i) = raw.parse::<i64>() {
        return Some(serde_json::Value::Number(i.into()));
    }
    if let Ok(f) = raw.parse::<f64>() {
        return serde_json::Number::from_f64(f).map(serde_json::Value::Number);
    }
    None
}

fn compare_json_values(lhs: &serde_json::Value, rhs: &serde_json::Value, op: &str) -> Option<bool> {
    if rhs.is_null() {
        return match op {
            "=" | "==" => Some(lhs.is_null()),
            "!=" | "<>" => Some(!lhs.is_null()),
            _ => None,
        };
    }

    if lhs.is_null() {
        return None;
    }

    let ord = match (lhs, rhs) {
        (serde_json::Value::Number(a), serde_json::Value::Number(b)) => {
            if let (Some(ai), Some(bi)) = (a.as_i64(), b.as_i64()) {
                ai.cmp(&bi)
            } else {
                a.as_f64()?.partial_cmp(&b.as_f64()?)?
            }
        }
        (serde_json::Value::String(a), serde_json::Value::String(b)) => a.cmp(b),
        (serde_json::Value::Bool(a), serde_json::Value::Bool(b)) => a.cmp(b),
        _ => return Some(false),
    };

    Some(match op {
        "=" | "==" => ord == std::cmp::Ordering::Equal,
        "!=" | "<>" => ord != std::cmp::Ordering::Equal,
        "<" => ord == std::cmp::Ordering::Less,
        "<=" => ord != std::cmp::Ordering::Greater,
        ">" => ord == std::cmp::Ordering::Greater,
        ">=" => ord != std::cmp::Ordering::Less,
        _ => return Some(false),
    })
}

/// Domain manager
pub struct DomainManager {
    domains: RwLock<HashMap<String, Domain>>,
}

impl DomainManager {
    pub fn new() -> Self {
        Self {
            domains: RwLock::new(HashMap::new()),
        }
    }

    /// Create a domain
    pub async fn create(&self, domain: Domain) -> Result<(), String> {
        let mut domains = self.domains.write().await;
        let key = domain.full_name();

        if domains.contains_key(&key) {
            return Err(format!("Domain {} already exists", key));
        }

        domains.insert(key, domain);
        Ok(())
    }

    /// Drop a domain
    pub async fn drop(&self, schema: &str, name: &str) -> Result<(), String> {
        let mut domains = self.domains.write().await;
        let key = format!("{}.{}", schema, name);

        domains
            .remove(&key)
            .ok_or_else(|| format!("Domain {} not found", key))?;
        Ok(())
    }

    /// Get a domain
    pub async fn get(&self, schema: &str, name: &str) -> Option<Domain> {
        let domains = self.domains.read().await;
        let key = format!("{}.{}", schema, name);
        domains.get(&key).cloned()
    }

    /// List all domains
    pub async fn list(&self, schema: Option<&str>) -> Vec<Domain> {
        let domains = self.domains.read().await;
        domains
            .values()
            .filter(|d| schema.map(|s| d.schema == s).unwrap_or(true))
            .cloned()
            .collect()
    }

    /// Add constraint to domain
    pub async fn add_constraint(
        &self,
        schema: &str,
        name: &str,
        constraint: DomainConstraint,
    ) -> Result<(), String> {
        let mut domains = self.domains.write().await;
        let key = format!("{}.{}", schema, name);

        let domain = domains
            .get_mut(&key)
            .ok_or_else(|| format!("Domain {} not found", key))?;

        if domain.constraints.iter().any(|c| c.name == constraint.name) {
            return Err(format!("Constraint {} already exists", constraint.name));
        }

        domain.constraints.push(constraint);
        Ok(())
    }

    /// Drop constraint from domain
    pub async fn drop_constraint(
        &self,
        schema: &str,
        name: &str,
        constraint_name: &str,
    ) -> Result<(), String> {
        let mut domains = self.domains.write().await;
        let key = format!("{}.{}", schema, name);

        let domain = domains
            .get_mut(&key)
            .ok_or_else(|| format!("Domain {} not found", key))?;

        domain.constraints.retain(|c| c.name != constraint_name);
        Ok(())
    }

    /// Validate value
    pub async fn validate(
        &self,
        schema: &str,
        name: &str,
        value: &serde_json::Value,
    ) -> Vec<String> {
        if let Some(domain) = self.get(schema, name).await {
            domain.validate(value)
        } else {
            vec![]
        }
    }
}

impl Default for DomainManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_numeric_range_constraint() {
        let domain = Domain::new("public", "percentage", "INT")
            .add_constraint("pct_range", "VALUE >= 0 AND VALUE <= 100");

        assert!(domain.validate(&json!(0)).is_empty());
        assert!(domain.validate(&json!(50)).is_empty());
        assert!(domain.validate(&json!(100)).is_empty());
        assert_eq!(domain.validate(&json!(-1)).len(), 1);
        assert_eq!(domain.validate(&json!(101)).len(), 1);
        // NULL is UNKNOWN for numeric comparisons unless NOT NULL / IS NOT NULL is set
        assert!(domain.validate(&json!(null)).is_empty());
    }

    #[test]
    fn test_string_inequality_constraint() {
        let domain = Domain::new("public", "username", "TEXT")
            .add_constraint("not_forbidden", "VALUE != 'forbidden'");

        assert!(domain.validate(&json!("alice")).is_empty());
        assert_eq!(domain.validate(&json!("forbidden")).len(), 1);

        let quoted = Domain::new("public", "label", "TEXT")
            .add_constraint("no_kw_split", "VALUE != 'a and b'");
        assert!(quoted.validate(&json!("a")).is_empty());
        assert_eq!(quoted.validate(&json!("a and b")).len(), 1);

        let escaped = Domain::new("public", "word", "TEXT")
            .add_constraint("not_contraction", "VALUE <> 'it''s'");
        assert!(escaped.validate(&json!("fine")).is_empty());
        assert_eq!(escaped.validate(&json!("it's")).len(), 1);
    }

    #[test]
    fn test_is_not_null_and_is_null() {
        let required = Domain::new("public", "req_text", "TEXT")
            .add_constraint("must_exist", "value is not null");
        assert_eq!(required.validate(&json!(null)).len(), 1);
        assert!(required.validate(&json!("ok")).is_empty());
        assert!(required.validate(&json!("")).is_empty());

        let always_null = Domain::new("public", "empty_only", "TEXT")
            .add_constraint("must_be_null", "VALUE IS NULL");
        assert!(always_null.validate(&json!(null)).is_empty());
        assert_eq!(always_null.validate(&json!("nope")).len(), 1);
    }

    #[test]
    fn test_or_and_precedence_and_literals() {
        let domain = Domain::new("public", "band", "INT")
            .add_constraint("band_check", "VALUE < 0 OR VALUE >= 10 AND VALUE <= 20");
        assert!(domain.validate(&json!(-5)).is_empty());
        assert!(domain.validate(&json!(15)).is_empty());
        assert_eq!(domain.validate(&json!(5)).len(), 1);
        assert_eq!(domain.validate(&json!(25)).len(), 1);

        let flag = Domain::new("public", "only_true", "BOOL")
            .add_constraint("is_true", "VALUE = true");
        assert!(flag.validate(&json!(true)).is_empty());
        assert_eq!(flag.validate(&json!(false)).len(), 1);

        let null_eq = Domain::new("public", "null_eq", "TEXT")
            .add_constraint("eq_null", "VALUE == null");
        assert!(null_eq.validate(&json!(null)).is_empty());
        assert_eq!(null_eq.validate(&json!("x")).len(), 1);
    }
}
