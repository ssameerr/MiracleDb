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
}
