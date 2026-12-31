//! Quality Module - Data validation and profiling

use crate::nucleus::{Cause, CauseSource, NucleusSystem};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Data profile statistics
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ColumnProfile {
    pub column_name: String,
    pub data_type: String,
    pub row_count: u64,
    pub null_count: u64,
    pub distinct_count: u64,
    pub min_value: Option<String>,
    pub max_value: Option<String>,
    pub avg_length: Option<f64>,
    pub patterns: Vec<(String, u32)>, // pattern -> count
}

/// Validation rule
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ValidationRule {
    pub name: String,
    pub column: String,
    pub rule_type: RuleType,
    pub enabled: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RuleType {
    NotNull,
    Unique,
    Range { min: f64, max: f64 },
    Regex { pattern: String },
    ForeignKey { table: String, column: String },
    Custom { expression: String },
}

/// Validation result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ValidationResult {
    pub rule_name: String,
    pub passed: bool,
    pub violations: u64,
    pub sample_violations: Vec<String>,
}

/// Aggregated data quality report with emitted Nucleus attention signals
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QualityReport {
    pub table: String,
    pub column: String,
    pub profile: ColumnProfile,
    pub completeness: f64,
    pub validation_results: Vec<ValidationResult>,
    pub outlier_indices: Vec<usize>,
    pub signaled_atoms: Vec<String>,
}

/// Data quality engine
pub struct QualityEngine {
    rules: tokio::sync::RwLock<Vec<ValidationRule>>,
}

impl QualityEngine {
    pub fn new() -> Self {
        Self {
            rules: tokio::sync::RwLock::new(Vec::new()),
        }
    }

    /// Profile column data
    pub fn profile_column(&self, column_name: &str, values: &[String]) -> ColumnProfile {
        let row_count = values.len() as u64;
        let null_count = values
            .iter()
            .filter(|v| v.is_empty() || v.as_str() == "null")
            .count() as u64;

        let mut distinct: std::collections::HashSet<&str> = std::collections::HashSet::new();
        let mut total_length = 0usize;
        let mut min_val: Option<&str> = None;
        let mut max_val: Option<&str> = None;

        for value in values {
            if !value.is_empty() {
                distinct.insert(value);
                total_length += value.len();

                min_val = Some(min_val.map_or(value.as_str(), |m| {
                    if value.as_str() < m {
                        value
                    } else {
                        m
                    }
                }));
                max_val = Some(max_val.map_or(value.as_str(), |m| {
                    if value.as_str() > m {
                        value
                    } else {
                        m
                    }
                }));
            }
        }

        let non_null_count = row_count - null_count;
        let avg_length = if non_null_count > 0 {
            Some(total_length as f64 / non_null_count as f64)
        } else {
            None
        };

        ColumnProfile {
            column_name: column_name.to_string(),
            data_type: "string".to_string(),
            row_count,
            null_count,
            distinct_count: distinct.len() as u64,
            min_value: min_val.map(|s| s.to_string()),
            max_value: max_val.map(|s| s.to_string()),
            avg_length,
            patterns: vec![],
        }
    }

    /// Add validation rule
    pub async fn add_rule(&self, rule: ValidationRule) {
        let mut rules = self.rules.write().await;
        rules.push(rule);
    }

    /// Validate data against rules
    pub async fn validate(&self, column: &str, values: &[String]) -> Vec<ValidationResult> {
        let rules = self.rules.read().await;
        let mut results = Vec::new();

        for rule in rules.iter().filter(|r| r.column == column && r.enabled) {
            let result = match &rule.rule_type {
                RuleType::NotNull => {
                    let violations = values.iter().filter(|v| v.is_empty()).count() as u64;
                    ValidationResult {
                        rule_name: rule.name.clone(),
                        passed: violations == 0,
                        violations,
                        sample_violations: vec![],
                    }
                }
                RuleType::Unique => {
                    let mut seen = std::collections::HashSet::new();
                    let mut duplicates = Vec::new();
                    for v in values {
                        if !seen.insert(v) {
                            duplicates.push(v.clone());
                        }
                    }
                    ValidationResult {
                        rule_name: rule.name.clone(),
                        passed: duplicates.is_empty(),
                        violations: duplicates.len() as u64,
                        sample_violations: duplicates.into_iter().take(5).collect(),
                    }
                }
                RuleType::Range { min, max } => {
                    let mut violations = 0u64;
                    let mut samples = Vec::new();
                    for v in values {
                        if let Ok(num) = v.parse::<f64>() {
                            if num < *min || num > *max {
                                violations += 1;
                                if samples.len() < 5 {
                                    samples.push(v.clone());
                                }
                            }
                        }
                    }
                    ValidationResult {
                        rule_name: rule.name.clone(),
                        passed: violations == 0,
                        violations,
                        sample_violations: samples,
                    }
                }
                RuleType::Regex { pattern } => {
                    let re = regex::Regex::new(pattern).unwrap();
                    let mut violations = 0u64;
                    let mut samples = Vec::new();
                    for v in values {
                        if !re.is_match(v) {
                            violations += 1;
                            if samples.len() < 5 {
                                samples.push(v.clone());
                            }
                        }
                    }
                    ValidationResult {
                        rule_name: rule.name.clone(),
                        passed: violations == 0,
                        violations,
                        sample_violations: samples,
                    }
                }
                _ => ValidationResult {
                    rule_name: rule.name.clone(),
                    passed: true,
                    violations: 0,
                    sample_violations: vec![],
                },
            };
            results.push(result);
        }

        results
    }

    /// Detect outliers using IQR method
    pub fn detect_outliers(&self, values: &[f64]) -> Vec<usize> {
        if values.len() < 4 {
            return vec![];
        }

        let mut sorted = values.to_vec();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let q1_idx = sorted.len() / 4;
        let q3_idx = 3 * sorted.len() / 4;

        let q1 = sorted[q1_idx];
        let q3 = sorted[q3_idx];
        let iqr = q3 - q1;

        let lower = q1 - 1.5 * iqr;
        let upper = q3 + 1.5 * iqr;

        values
            .iter()
            .enumerate()
            .filter(|(_, &v)| v < lower || v > upper)
            .map(|(i, _)| i)
            .collect()
    }

    /// Calculate completeness score
    pub fn completeness_score(&self, profile: &ColumnProfile) -> f64 {
        if profile.row_count == 0 {
            return 1.0;
        }
        1.0 - (profile.null_count as f64 / profile.row_count as f64)
    }

    /// Evaluate column data quality and emit structured causal attention signals into Nucleus
    pub async fn evaluate_and_signal(
        &self,
        table: &str,
        column: &str,
        values: &[String],
        numeric_values: Option<&[f64]>,
        min_completeness: f64,
        nucleus: &NucleusSystem,
    ) -> QualityReport {
        let profile = self.profile_column(column, values);
        let completeness = self.completeness_score(&profile);
        let validation_results = self.validate(column, values).await;
        let outlier_indices = numeric_values
            .map(|nums| self.detect_outliers(nums))
            .unwrap_or_default();

        let source_id = format!("sql:{}", table);
        let mut signaled_atoms = Vec::new();

        // 1. Validation rule failures
        for res in &validation_results {
            if !res.passed {
                let atom_id = format!("signal:quality_rule:{}:{}:{}", table, column, res.rule_name);
                let payload = serde_json::json!({
                    "kind": "quality_rule",
                    "table": table,
                    "column": column,
                    "rule_name": &res.rule_name,
                    "violations": res.violations,
                    "sample_violations": &res.sample_violations,
                });
                let cause = Cause::new(
                    CauseSource::Sql,
                    format!(
                        "quality rule '{}' failed on {}.{}: {} violations",
                        res.rule_name, table, column, res.violations
                    ),
                )
                .with_source_id(source_id.clone());

                nucleus.upsert_signal(&atom_id, payload, 0.82, cause).await;
                signaled_atoms.push(atom_id);
            }
        }

        // 2. Numeric outlier detections
        if !outlier_indices.is_empty() {
            let atom_id = format!("signal:quality_outlier:{}:{}", table, column);
            let payload = serde_json::json!({
                "kind": "quality_outlier",
                "table": table,
                "column": column,
                "outlier_count": outlier_indices.len(),
                "outlier_indices": &outlier_indices,
            });
            let cause = Cause::new(
                CauseSource::Sql,
                format!(
                    "detected {} numeric outliers in {}.{}",
                    outlier_indices.len(),
                    table,
                    column
                ),
            )
            .with_source_id(source_id.clone());

            nucleus.upsert_signal(&atom_id, payload, 0.78, cause).await;
            signaled_atoms.push(atom_id);
        }

        // 3. Completeness threshold breach
        if completeness < min_completeness {
            let atom_id = format!("signal:quality_completeness:{}:{}", table, column);
            let payload = serde_json::json!({
                "kind": "quality_completeness",
                "table": table,
                "column": column,
                "completeness": completeness,
                "min_completeness": min_completeness,
                "null_count": profile.null_count,
                "row_count": profile.row_count,
            });
            let cause = Cause::new(
                CauseSource::Sql,
                format!(
                    "completeness {:.3} below threshold {:.3} for {}.{}",
                    completeness, min_completeness, table, column
                ),
            )
            .with_source_id(source_id);

            nucleus.upsert_signal(&atom_id, payload, 0.72, cause).await;
            signaled_atoms.push(atom_id);
        }

        QualityReport {
            table: table.to_string(),
            column: column.to_string(),
            profile,
            completeness,
            validation_results,
            outlier_indices,
            signaled_atoms,
        }
    }
}

impl Default for QualityEngine {
    fn default() -> Self {
        Self::new()
    }
}

/// Validate a JSON value against a practical subset of JSON Schema (Draft-07 style).
///
/// Supported keywords: `type` (string or array of strings), `required`, `properties`,
/// `minimum`, `maximum`, `minLength`, `maxLength`, `pattern`, `enum`, and `items`.
/// Returns human-readable validation errors; an empty `Vec` means the value is valid.
pub fn validate_json_schema(
    value: &serde_json::Value,
    schema: &serde_json::Value,
) -> Vec<String> {
    let mut errors = Vec::new();
    validate_value(value, schema, "$", &mut errors);
    errors
}

fn validate_value(
    value: &serde_json::Value,
    schema: &serde_json::Value,
    path: &str,
    errors: &mut Vec<String>,
) {
    let obj = match schema.as_object() {
        Some(obj) => obj,
        None => return,
    };

    if let Some(type_val) = obj.get("type") {
        match type_val {
            serde_json::Value::String(expected) => {
                if !matches_json_type(value, expected) {
                    errors.push(format!(
                        "{}: expected type '{}', got '{}'",
                        path,
                        expected,
                        json_type_name(value)
                    ));
                }
            }
            serde_json::Value::Array(expected_types) => {
                let allowed: Vec<&str> = expected_types.iter().filter_map(|t| t.as_str()).collect();
                if !allowed.iter().any(|t| matches_json_type(value, t)) {
                    errors.push(format!(
                        "{}: expected one of types [{}], got '{}'",
                        path,
                        allowed.join(", "),
                        json_type_name(value)
                    ));
                }
            }
            _ => {}
        }
    }

    if let Some(allowed) = obj.get("enum").and_then(|v| v.as_array()) {
        if !allowed.contains(value) {
            errors.push(format!(
                "{}: value {} is not in enum {:?}",
                path, value, allowed
            ));
        }
    }

    if let Some(map) = value.as_object() {
        if let Some(required) = obj.get("required").and_then(|v| v.as_array()) {
            for field in required {
                if let Some(name) = field.as_str() {
                    if !map.contains_key(name) {
                        errors.push(format!("{}: missing required property '{}'", path, name));
                    }
                }
            }
        }

        if let Some(properties) = obj.get("properties").and_then(|v| v.as_object()) {
            for (prop_name, prop_schema) in properties {
                if let Some(prop_val) = map.get(prop_name) {
                    let child_path = format!("{}.{}", path, prop_name);
                    validate_value(prop_val, prop_schema, &child_path, errors);
                }
            }
        }
    }

    if let Some(num) = value.as_f64() {
        if let Some(min) = obj.get("minimum").and_then(|v| v.as_f64()) {
            if num < min {
                errors.push(format!("{}: value {} is less than minimum {}", path, num, min));
            }
        }
        if let Some(max) = obj.get("maximum").and_then(|v| v.as_f64()) {
            if num > max {
                errors.push(format!(
                    "{}: value {} is greater than maximum {}",
                    path, num, max
                ));
            }
        }
    }

    if let Some(s) = value.as_str() {
        let char_len = s.chars().count() as u64;
        if let Some(min_len) = obj.get("minLength").and_then(|v| v.as_u64()) {
            if char_len < min_len {
                errors.push(format!(
                    "{}: string length {} is less than minLength {}",
                    path, char_len, min_len
                ));
            }
        }
        if let Some(max_len) = obj.get("maxLength").and_then(|v| v.as_u64()) {
            if char_len > max_len {
                errors.push(format!(
                    "{}: string length {} is greater than maxLength {}",
                    path, char_len, max_len
                ));
            }
        }
        if let Some(pattern) = obj.get("pattern").and_then(|v| v.as_str()) {
            match regex::Regex::new(pattern) {
                Ok(re) => {
                    if !re.is_match(s) {
                        errors.push(format!(
                            "{}: string '{}' does not match pattern '{}'",
                            path, s, pattern
                        ));
                    }
                }
                Err(err) => {
                    errors.push(format!(
                        "{}: invalid regex pattern '{}': {}",
                        path, pattern, err
                    ));
                }
            }
        }
    }

    if let Some(items) = value.as_array() {
        if let Some(item_schema) = obj.get("items") {
            for (idx, item) in items.iter().enumerate() {
                let child_path = format!("{}[{}]", path, idx);
                validate_value(item, item_schema, &child_path, errors);
            }
        }
    }
}

fn matches_json_type(value: &serde_json::Value, expected: &str) -> bool {
    match expected {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "number" => value.is_number(),
        "integer" => {
            value.is_i64()
                || value.is_u64()
                || value
                    .as_f64()
                    .map_or(false, |n| n.is_finite() && n.fract() == 0.0)
        }
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => false,
    }
}

fn json_type_name(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

fn canonical_json(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = String::from("{");
            for (i, k) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k).unwrap_or_default());
                out.push(':');
                out.push_str(&canonical_json(&map[*k]));
            }
            out.push('}');
            out
        }
        serde_json::Value::Array(arr) => {
            let mut out = String::from("[");
            for (i, v) in arr.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&canonical_json(v));
            }
            out.push(']');
            out
        }
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

/// Deduplicate rows by the tuple of `key_fields` (or by full canonical JSON value when
/// `key_fields` is empty), preserving first-seen order.
/// Returns `(unique_rows, duplicates_removed)`.
pub fn deduplicate_rows(
    rows: Vec<serde_json::Value>,
    key_fields: &[String],
) -> (Vec<serde_json::Value>, usize) {
    let mut seen: std::collections::HashSet<Vec<String>> = std::collections::HashSet::new();
    let mut unique = Vec::new();
    let mut duplicates_removed = 0usize;

    for row in rows {
        let key = if key_fields.is_empty() {
            vec![canonical_json(&row)]
        } else {
            key_fields
                .iter()
                .map(|field| canonical_json(row.get(field).unwrap_or(&serde_json::Value::Null)))
                .collect()
        };

        if seen.insert(key) {
            unique.push(row);
        } else {
            duplicates_removed += 1;
        }
    }

    (unique, duplicates_removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_evaluate_and_signal_emits_rule_outlier_and_completeness_signals() {
        let engine = QualityEngine::new();
        let nucleus = NucleusSystem::new();

        engine
            .add_rule(ValidationRule {
                name: "positive_amount".to_string(),
                column: "amount".to_string(),
                rule_type: RuleType::Range {
                    min: 0.0,
                    max: 1000.0,
                },
                enabled: true,
            })
            .await;

        let values: Vec<String> = vec![
            "10.0".to_string(),
            "12.0".to_string(),
            "11.0".to_string(),
            "".to_string(),
            "null".to_string(),
            "5000.0".to_string(),
        ];
        let numeric_values = vec![10.0, 11.0, 12.0, 10.5, 11.5, 12.5, 5000.0];

        let report = engine
            .evaluate_and_signal(
                "orders",
                "amount",
                &values,
                Some(&numeric_values),
                0.9,
                &nucleus,
            )
            .await;

        assert_eq!(report.table, "orders");
        assert_eq!(report.column, "amount");
        assert!(report.completeness < 0.9);
        assert_eq!(report.outlier_indices, vec![6]);
        assert_eq!(report.validation_results.len(), 1);
        assert!(!report.validation_results[0].passed);
        assert_eq!(
            report.signaled_atoms,
            vec![
                "signal:quality_rule:orders:amount:positive_amount".to_string(),
                "signal:quality_outlier:orders:amount".to_string(),
                "signal:quality_completeness:orders:amount".to_string(),
            ]
        );

        let rule_atom = nucleus
            .get_atom("signal:quality_rule:orders:amount:positive_amount")
            .await
            .expect("rule signal atom should exist");
        assert_eq!(rule_atom.spin, 0.82);
        let rule_cause = rule_atom.last_cause.expect("rule cause should be set");
        assert_eq!(rule_cause.source, CauseSource::Sql);
        assert_eq!(rule_cause.source_id.as_deref(), Some("sql:orders"));
        assert!(rule_cause.reason.contains("positive_amount"));

        let outlier_atom = nucleus
            .get_atom("signal:quality_outlier:orders:amount")
            .await
            .expect("outlier signal atom should exist");
        assert_eq!(outlier_atom.spin, 0.78);
        let outlier_cause = outlier_atom
            .last_cause
            .expect("outlier cause should be set");
        assert_eq!(outlier_cause.source, CauseSource::Sql);
        assert_eq!(outlier_cause.source_id.as_deref(), Some("sql:orders"));
        assert!(outlier_cause.reason.contains("orders.amount"));

        let completeness_atom = nucleus
            .get_atom("signal:quality_completeness:orders:amount")
            .await
            .expect("completeness signal atom should exist");
        assert_eq!(completeness_atom.spin, 0.72);
        let completeness_cause = completeness_atom
            .last_cause
            .expect("completeness cause should be set");
        assert_eq!(completeness_cause.source, CauseSource::Sql);
        assert_eq!(completeness_cause.source_id.as_deref(), Some("sql:orders"));
        assert!(completeness_cause.reason.contains("orders.amount"));
    }

    #[test]
    fn test_detect_outliers_handles_nan_without_panicking() {
        let engine = QualityEngine::new();
        let values = vec![1.0, f64::NAN, 2.0, 3.0, 4.0];
        let _ = engine.detect_outliers(&values);
    }

    #[test]
    fn test_validate_json_schema_valid_nested_object() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["id", "email", "tags", "age"],
            "properties": {
                "id": { "type": "integer", "minimum": 1 },
                "email": { "type": "string", "minLength": 5, "maxLength": 100, "pattern": "^[^@]+@[^@]+\\.[^@]+$" },
                "age": { "type": "number", "minimum": 0, "maximum": 150 },
                "role": { "type": "string", "enum": ["admin", "user", "guest"] },
                "nickname": { "type": ["string", "null"], "minLength": 2 },
                "tags": {
                    "type": "array",
                    "items": { "type": "string", "minLength": 1 }
                }
            }
        });

        let valid = serde_json::json!({
            "id": 42,
            "email": "alice@example.com",
            "age": 30.5,
            "role": "admin",
            "nickname": null,
            "tags": ["rust", "db"]
        });

        assert!(validate_json_schema(&valid, &schema).is_empty());
    }

    #[test]
    fn test_validate_json_schema_type_and_integer_checks() {
        let str_schema = serde_json::json!({ "type": "string" });
        let errs = validate_json_schema(&serde_json::json!(123), &str_schema);
        assert_eq!(errs.len(), 1);
        assert!(errs[0].contains("expected type 'string'"));

        let union_schema = serde_json::json!({ "type": ["string", "boolean"] });
        assert!(validate_json_schema(&serde_json::json!("ok"), &union_schema).is_empty());
        assert!(validate_json_schema(&serde_json::json!(true), &union_schema).is_empty());
        let errs = validate_json_schema(&serde_json::json!(99), &union_schema);
        assert_eq!(errs.len(), 1);
        assert!(errs[0].contains("expected one of types [string, boolean]"));

        let int_schema = serde_json::json!({ "type": "integer" });
        assert!(validate_json_schema(&serde_json::json!(7), &int_schema).is_empty());
        assert!(validate_json_schema(&serde_json::json!(7.0), &int_schema).is_empty());
        assert!(!validate_json_schema(&serde_json::json!(7.5), &int_schema).is_empty());
        assert!(!validate_json_schema(&serde_json::json!("7"), &int_schema).is_empty());
    }

    #[test]
    fn test_validate_json_schema_required_and_numeric_bounds() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["name", "score"],
            "properties": {
                "score": { "type": "number", "minimum": 0, "maximum": 100 }
            }
        });

        let missing = serde_json::json!({ "name": "alice" });
        let errs = validate_json_schema(&missing, &schema);
        assert_eq!(errs.len(), 1);
        assert!(errs[0].contains("missing required property 'score'"));

        let low = serde_json::json!({ "name": "alice", "score": -1 });
        let errs = validate_json_schema(&low, &schema);
        assert_eq!(errs.len(), 1);
        assert!(errs[0].contains("$.score") && errs[0].contains("minimum"));

        let high = serde_json::json!({ "name": "alice", "score": 101 });
        let errs = validate_json_schema(&high, &schema);
        assert_eq!(errs.len(), 1);
        assert!(errs[0].contains("$.score") && errs[0].contains("maximum"));

        let exact = serde_json::json!({ "name": "alice", "score": 100 });
        assert!(validate_json_schema(&exact, &schema).is_empty());
    }

    #[test]
    fn test_validate_json_schema_string_length_pattern_and_enum() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "code": { "type": "string", "minLength": 2, "maxLength": 4, "pattern": "^[a-zé]+$" },
                "status": { "enum": ["open", "closed"] }
            }
        });

        // Two Unicode chars ("éé") is 4 UTF-8 bytes but 2 chars: valid.
        let unicode_ok = serde_json::json!({ "code": "éé", "status": "open" });
        assert!(validate_json_schema(&unicode_ok, &schema).is_empty());

        let too_short = serde_json::json!({ "code": "a", "status": "pending" });
        let errs = validate_json_schema(&too_short, &schema);
        assert_eq!(errs.len(), 2);
        assert!(errs.iter().any(|e| e.contains("minLength")));
        assert!(errs.iter().any(|e| e.contains("enum")));

        let too_long_bad_pat = serde_json::json!({ "code": "ABCDE", "status": "closed" });
        let errs = validate_json_schema(&too_long_bad_pat, &schema);
        assert_eq!(errs.len(), 2);
        assert!(errs.iter().any(|e| e.contains("maxLength")));
        assert!(errs.iter().any(|e| e.contains("pattern")));

        let bad_regex_schema = serde_json::json!({ "type": "string", "pattern": "[unclosed" });
        let errs = validate_json_schema(&serde_json::json!("abc"), &bad_regex_schema);
        assert_eq!(errs.len(), 1);
        assert!(errs[0].contains("invalid regex pattern"));
    }

    #[test]
    fn test_validate_json_schema_nested_array_items() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "orders": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["sku", "qty"],
                        "properties": {
                            "sku": { "type": "string", "pattern": "^[A-Z]{3}$" },
                            "qty": { "type": "integer", "minimum": 1 }
                        }
                    }
                }
            }
        });

        let value = serde_json::json!({
            "orders": [
                { "sku": "ABC", "qty": 2 },
                { "sku": "bad", "qty": 0 },
                { "sku": "XYZ" }
            ]
        });

        let errs = validate_json_schema(&value, &schema);
        assert_eq!(errs.len(), 3);
        assert!(errs.iter().any(|e| e.contains("$.orders[1].sku")));
        assert!(errs.iter().any(|e| e.contains("$.orders[1].qty")));
        assert!(errs
            .iter()
            .any(|e| e.contains("$.orders[2]") && e.contains("missing required property 'qty'")));
    }

    #[test]
    fn test_deduplicate_rows_with_key_fields() {
        let rows = vec![
            serde_json::json!({ "org": "acme", "user": "u1", "val": 1 }),
            serde_json::json!({ "org": "acme", "user": "u2", "val": 2 }),
            serde_json::json!({ "org": "acme", "user": "u1", "val": 99 }),
            serde_json::json!({ "org": "beta", "user": "u1", "val": 3 }),
            serde_json::json!({ "org": "acme", "user": "u2", "val": 100 }),
        ];
        let keys = vec!["org".to_string(), "user".to_string()];

        let (unique, removed) = deduplicate_rows(rows, &keys);
        assert_eq!(removed, 2);
        assert_eq!(
            unique,
            vec![
                serde_json::json!({ "org": "acme", "user": "u1", "val": 1 }),
                serde_json::json!({ "org": "acme", "user": "u2", "val": 2 }),
                serde_json::json!({ "org": "beta", "user": "u1", "val": 3 }),
            ]
        );
    }

    #[test]
    fn test_deduplicate_rows_empty_key_fields_canonical() {
        let mut reordered = serde_json::Map::new();
        reordered.insert("b".to_string(), serde_json::json!(2));
        reordered.insert("a".to_string(), serde_json::json!(1));

        let rows = vec![
            serde_json::json!({ "a": 1, "b": 2 }),
            serde_json::json!({ "a": 1, "b": 3 }),
            serde_json::Value::Object(reordered),
            serde_json::json!({ "a": 1, "b": 3 }),
        ];

        let (unique, removed) = deduplicate_rows(rows, &[]);
        assert_eq!(removed, 2);
        assert_eq!(
            unique,
            vec![
                serde_json::json!({ "a": 1, "b": 2 }),
                serde_json::json!({ "a": 1, "b": 3 }),
            ]
        );
    }
}
