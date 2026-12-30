//! Data Governance Module - PII detection, retention policies, GDPR compliance

use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use tokio::sync::RwLock;

/// Data classification levels
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DataClassification {
    Public,
    Internal,
    Confidential,
    Restricted,
    PII,
    PHI,
    PCI,
}

/// Column classification
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ColumnClassification {
    pub table: String,
    pub column: String,
    pub classification: DataClassification,
    pub detected_patterns: Vec<String>,
    pub retention_days: Option<i64>,
}

/// Retention policy
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RetentionPolicy {
    pub name: String,
    pub table_pattern: String,
    pub retention_days: i64,
    pub action: RetentionAction,
    pub enabled: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RetentionAction {
    Delete,
    Archive,
    Anonymize,
}

/// Consent record for GDPR
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConsentRecord {
    pub user_id: String,
    pub consent_type: String,
    pub granted: bool,
    pub granted_at: Option<i64>,
    pub revoked_at: Option<i64>,
    pub purpose: String,
}

/// Data subject request (GDPR)
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DataSubjectRequest {
    pub id: String,
    pub user_id: String,
    pub request_type: DSRType,
    pub status: DSRStatus,
    pub created_at: i64,
    pub completed_at: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum DSRType {
    Access,
    Rectification,
    Erasure,
    Portability,
    Restriction,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum DSRStatus {
    Pending,
    InProgress,
    Completed,
    Rejected,
}

/// PII detector patterns
pub struct PIIDetector {
    patterns: Vec<(String, Regex, DataClassification)>,
}

impl PIIDetector {
    pub fn new() -> Self {
        let patterns = vec![
            (
                "email".to_string(),
                Regex::new(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}").unwrap(),
                DataClassification::PII,
            ),
            (
                "ssn".to_string(),
                Regex::new(r"\d{3}-\d{2}-\d{4}").unwrap(),
                DataClassification::PII,
            ),
            (
                "phone".to_string(),
                Regex::new(r"\+?1?[-.\s]?\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}|\d{3}[-.\s]?\d{4}")
                    .unwrap(),
                DataClassification::PII,
            ),
            (
                "credit_card".to_string(),
                Regex::new(r"\d{4}[\s-]?\d{4}[\s-]?\d{4}[\s-]?\d{4}").unwrap(),
                DataClassification::PCI,
            ),
            (
                "ip_address".to_string(),
                Regex::new(r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}").unwrap(),
                DataClassification::PII,
            ),
            (
                "mrn".to_string(),
                Regex::new(r"(?i)\bMRN(?:[-:#]|\s)*\d{6,10}\b").unwrap(),
                DataClassification::PHI,
            ),
            (
                "icd10".to_string(),
                Regex::new(r"\b[A-Z]\d{2}(?:\.[0-9A-Z]{1,4})?\b").unwrap(),
                DataClassification::PHI,
            ),
            (
                "dob".to_string(),
                Regex::new(
                    r"(?i)\b(?:DOB|date[\s_-]*of[\s_-]*birth)\s*[:=\-]?\s*(?:\d{4}[-/]\d{1,2}[-/]\d{1,2}|\d{1,2}[-/]\d{1,2}[-/]\d{4})\b",
                )
                .unwrap(),
                DataClassification::PHI,
            ),
        ];
        Self { patterns }
    }

    /// Detect PII in text
    pub fn detect(&self, text: &str) -> Vec<(String, DataClassification)> {
        let mut detected = Vec::new();
        for (name, pattern, classification) in &self.patterns {
            if pattern.is_match(text) {
                detected.push((name.clone(), classification.clone()));
            }
        }
        detected
    }

    /// Scan column data and classify
    pub fn scan_column(&self, values: &[String]) -> Option<DataClassification> {
        let mut classifications = HashMap::new();

        for value in values.iter().take(100) {
            // Sample first 100 values
            for (name, class) in self.detect(value) {
                *classifications.entry(class).or_insert(0) += 1;
            }
        }

        // Return highest classification if any detected
        if classifications.contains_key(&DataClassification::PCI) {
            Some(DataClassification::PCI)
        } else if classifications.contains_key(&DataClassification::PHI) {
            Some(DataClassification::PHI)
        } else if classifications.contains_key(&DataClassification::PII) {
            Some(DataClassification::PII)
        } else {
            None
        }
    }
}

impl Default for PIIDetector {
    fn default() -> Self {
        Self::new()
    }
}

/// Data governance manager
pub struct GovernanceManager {
    classifications: RwLock<HashMap<String, ColumnClassification>>,
    retention_policies: RwLock<Vec<RetentionPolicy>>,
    consent_records: RwLock<HashMap<String, Vec<ConsentRecord>>>,
    dsr_requests: RwLock<Vec<DataSubjectRequest>>,
    pii_detector: PIIDetector,
}

impl GovernanceManager {
    pub fn new() -> Self {
        Self {
            classifications: RwLock::new(HashMap::new()),
            retention_policies: RwLock::new(Vec::new()),
            consent_records: RwLock::new(HashMap::new()),
            dsr_requests: RwLock::new(Vec::new()),
            pii_detector: PIIDetector::new(),
        }
    }

    /// Classify a column
    pub async fn classify_column(
        &self,
        table: &str,
        column: &str,
        data_sample: &[String],
    ) -> ColumnClassification {
        let classification = self
            .pii_detector
            .scan_column(data_sample)
            .unwrap_or(DataClassification::Internal);

        let col_class = ColumnClassification {
            table: table.to_string(),
            column: column.to_string(),
            classification,
            detected_patterns: vec![],
            retention_days: None,
        };

        let key = format!("{}.{}", table, column);
        let mut classifications = self.classifications.write().await;
        classifications.insert(key, col_class.clone());

        col_class
    }

    /// Add retention policy
    pub async fn add_retention_policy(&self, policy: RetentionPolicy) {
        let mut policies = self.retention_policies.write().await;
        policies.push(policy);
    }

    /// Get applicable retention policy for a table
    pub async fn get_retention_policy(&self, table: &str) -> Option<RetentionPolicy> {
        let policies = self.retention_policies.read().await;
        for policy in policies.iter() {
            if table.contains(&policy.table_pattern) || policy.table_pattern == "*" {
                return Some(policy.clone());
            }
        }
        None
    }

    /// Record user consent
    pub async fn record_consent(&self, user_id: &str, consent: ConsentRecord) {
        let mut records = self.consent_records.write().await;
        records
            .entry(user_id.to_string())
            .or_insert_with(Vec::new)
            .push(consent);
    }

    /// Check if user has given consent
    pub async fn has_consent(&self, user_id: &str, consent_type: &str) -> bool {
        let records = self.consent_records.read().await;
        if let Some(user_consents) = records.get(user_id) {
            for consent in user_consents.iter().rev() {
                if consent.consent_type == consent_type {
                    return consent.granted && consent.revoked_at.is_none();
                }
            }
        }
        false
    }

    /// Create data subject request (GDPR)
    pub async fn create_dsr(&self, user_id: &str, request_type: DSRType) -> DataSubjectRequest {
        let request = DataSubjectRequest {
            id: uuid::Uuid::new_v4().to_string(),
            user_id: user_id.to_string(),
            request_type,
            status: DSRStatus::Pending,
            created_at: chrono::Utc::now().timestamp(),
            completed_at: None,
        };

        let mut requests = self.dsr_requests.write().await;
        requests.push(request.clone());
        request
    }

    /// Handle right to erasure (GDPR Article 17)
    pub async fn execute_erasure(&self, user_id: &str) -> Result<Vec<String>, String> {
        // In production: would iterate through all tables and delete user data
        let affected_tables = vec![
            "users".to_string(),
            "orders".to_string(),
            "sessions".to_string(),
        ];

        // Mark DSR as completed
        let mut requests = self.dsr_requests.write().await;
        for request in requests.iter_mut() {
            if request.user_id == user_id && matches!(request.request_type, DSRType::Erasure) {
                request.status = DSRStatus::Completed;
                request.completed_at = Some(chrono::Utc::now().timestamp());
            }
        }

        Ok(affected_tables)
    }

    /// Export user data (GDPR Article 20 - Data Portability)
    pub async fn export_user_data(&self, user_id: &str) -> Result<serde_json::Value, String> {
        // In production: would gather all user data from all tables
        let export = serde_json::json!({
            "user_id": user_id,
            "exported_at": chrono::Utc::now().to_rfc3339(),
            "data": {
                "profile": {},
                "preferences": {},
                "activity": []
            }
        });

        Ok(export)
    }

    /// Handle right to erasure (GDPR Article 17) against a live MiracleEngine
    pub async fn execute_erasure_with_engine(
        &self,
        user_id: &str,
        engine: &crate::engine::MiracleEngine,
    ) -> Result<Vec<String>, String> {
        let escaped_user_id = user_id.replace('\'', "''");
        let mut affected_tables = Vec::new();

        for table in engine.list_tables().await {
            let Some(schema) = engine.get_table_schema(&table).await else {
                continue;
            };
            let target_col = if schema.field_with_name("user_id").is_ok() {
                Some("user_id")
            } else if schema.field_with_name("id").is_ok() {
                Some("id")
            } else {
                None
            };

            if let Some(col) = target_col {
                let escaped_table = table.replace('"', "\"\"");
                let sql = format!(
                    "DELETE FROM \"{}\" WHERE \"{}\" = '{}'",
                    escaped_table, col, escaped_user_id
                );
                engine
                    .query(&sql)
                    .await
                    .map_err(|e| format!("Failed to erase from table {}: {}", table, e))?
                    .collect()
                    .await
                    .map_err(|e| format!("Failed to collect erasure for table {}: {}", table, e))?;
                affected_tables.push(table);
            }
        }

        // Mark matching erasure DSRs as completed
        let mut requests = self.dsr_requests.write().await;
        for request in requests.iter_mut() {
            if request.user_id == user_id && matches!(request.request_type, DSRType::Erasure) {
                request.status = DSRStatus::Completed;
                request.completed_at = Some(chrono::Utc::now().timestamp());
            }
        }

        Ok(affected_tables)
    }

    /// Export user data (GDPR Article 20 - Data Portability) from a live MiracleEngine
    pub async fn export_user_data_with_engine(
        &self,
        user_id: &str,
        engine: &crate::engine::MiracleEngine,
    ) -> Result<serde_json::Value, String> {
        let escaped_user_id = user_id.replace('\'', "''");
        let mut data = serde_json::Map::new();

        for table in engine.list_tables().await {
            let Some(schema) = engine.get_table_schema(&table).await else {
                continue;
            };
            let target_col = if schema.field_with_name("user_id").is_ok() {
                Some("user_id")
            } else if schema.field_with_name("id").is_ok() {
                Some("id")
            } else {
                None
            };

            if let Some(col) = target_col {
                let escaped_table = table.replace('"', "\"\"");
                let sql = format!(
                    "SELECT * FROM \"{}\" WHERE \"{}\" = '{}'",
                    escaped_table, col, escaped_user_id
                );
                let batches = engine
                    .query(&sql)
                    .await
                    .map_err(|e| format!("Failed to query table {}: {}", table, e))?
                    .collect()
                    .await
                    .map_err(|e| format!("Failed to collect rows from table {}: {}", table, e))?;
                let rows = batches_to_json(&batches)?;
                data.insert(table, rows);
            }
        }

        Ok(serde_json::json!({
            "user_id": user_id,
            "exported_at": chrono::Utc::now().to_rfc3339(),
            "data": serde_json::Value::Object(data),
        }))
    }

    /// Get all classified columns
    pub async fn get_all_classifications(&self) -> Vec<ColumnClassification> {
        let classifications = self.classifications.read().await;
        classifications.values().cloned().collect()
    }

    /// Get columns by classification
    pub async fn get_columns_by_classification(
        &self,
        class: DataClassification,
    ) -> Vec<ColumnClassification> {
        let classifications = self.classifications.read().await;
        classifications
            .values()
            .filter(|c| c.classification == class)
            .cloned()
            .collect()
    }
}

impl Default for GovernanceManager {
    fn default() -> Self {
        Self::new()
    }
}

fn batches_to_json(
    batches: &[arrow::record_batch::RecordBatch],
) -> Result<serde_json::Value, String> {
    let refs: Vec<&arrow::record_batch::RecordBatch> =
        batches.iter().filter(|b| b.num_rows() > 0).collect();
    if refs.is_empty() {
        return Ok(serde_json::Value::Array(Vec::new()));
    }
    let mut buf = Vec::new();
    let mut writer = arrow::json::ArrayWriter::new(&mut buf);
    writer.write_batches(&refs).map_err(|e| e.to_string())?;
    writer.finish().map_err(|e| e.to_string())?;
    serde_json::from_slice(&buf).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{EngineConfig, MiracleEngine};
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use std::sync::Arc;
    use tempfile::TempDir;

    #[test]
    fn test_phi_detector_classifies_mrn_and_icd10() {
        let detector = PIIDetector::new();

        let mrn_hits = detector.detect("MRN-123456");
        assert!(mrn_hits
            .iter()
            .any(|(name, class)| name == "mrn" && *class == DataClassification::PHI));
        assert_eq!(
            detector.scan_column(&["MRN-123456".to_string()]),
            Some(DataClassification::PHI)
        );

        let icd_hits = detector.detect("E11.9");
        assert!(icd_hits
            .iter()
            .any(|(name, class)| name == "icd10" && *class == DataClassification::PHI));
        assert!(detector
            .detect("I10")
            .iter()
            .any(|(name, class)| name == "icd10" && *class == DataClassification::PHI));
        assert_eq!(
            detector.scan_column(&["E11.9".to_string(), "I10".to_string()]),
            Some(DataClassification::PHI)
        );

        let dob_hits = detector.detect("DOB: 1990-05-14");
        assert!(dob_hits
            .iter()
            .any(|(name, class)| name == "dob" && *class == DataClassification::PHI));
        assert_eq!(
            detector.scan_column(&["DOB: 1990-05-14".to_string()]),
            Some(DataClassification::PHI)
        );

        assert_eq!(
            detector.scan_column(&["alice@example.com".to_string()]),
            Some(DataClassification::PII)
        );
    }

    #[tokio::test]
    async fn test_export_user_data_with_engine_returns_real_rows() {
        let temp_dir = TempDir::new().unwrap();
        let engine = MiracleEngine::with_config(EngineConfig {
            data_dir: temp_dir.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("user_id", DataType::Utf8, false),
            Field::new("email", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["u1", "u2"])),
                Arc::new(StringArray::from(vec!["u1@example.com", "u2@example.com"])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("profiles", Arc::new(table))
            .unwrap();

        let manager = GovernanceManager::new();
        let export = manager
            .export_user_data_with_engine("u1", &engine)
            .await
            .unwrap();

        assert_eq!(export["user_id"], "u1");
        let rows = export["data"]["profiles"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["user_id"], "u1");
        assert_eq!(rows[0]["email"], "u1@example.com");
    }
}
