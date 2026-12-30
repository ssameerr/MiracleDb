//! Diff Module - Data comparison and change detection

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Diff type
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum DiffType {
    Added,
    Removed,
    Modified,
    Unchanged,
}

/// Field diff
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FieldDiff {
    pub field: String,
    pub old_value: Option<serde_json::Value>,
    pub new_value: Option<serde_json::Value>,
    pub diff_type: DiffType,
}

/// Row diff
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RowDiff {
    pub key: String,
    pub diff_type: DiffType,
    pub fields: Vec<FieldDiff>,
}

/// Table diff result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TableDiff {
    pub added: usize,
    pub removed: usize,
    pub modified: usize,
    pub unchanged: usize,
    pub rows: Vec<RowDiff>,
}

/// Data differ
pub struct Differ;

impl Differ {
    /// Compare two rows
    pub fn diff_rows(old: &serde_json::Value, new: &serde_json::Value) -> Vec<FieldDiff> {
        let mut diffs = Vec::new();

        let old_obj = old.as_object();
        let new_obj = new.as_object();

        match (old_obj, new_obj) {
            (Some(old_map), Some(new_map)) => {
                let all_keys: HashSet<_> = old_map.keys().chain(new_map.keys()).collect();

                for key in all_keys {
                    let old_val = old_map.get(key);
                    let new_val = new_map.get(key);

                    match (old_val, new_val) {
                        (None, Some(v)) => {
                            diffs.push(FieldDiff {
                                field: key.clone(),
                                old_value: None,
                                new_value: Some(v.clone()),
                                diff_type: DiffType::Added,
                            });
                        }
                        (Some(v), None) => {
                            diffs.push(FieldDiff {
                                field: key.clone(),
                                old_value: Some(v.clone()),
                                new_value: None,
                                diff_type: DiffType::Removed,
                            });
                        }
                        (Some(old_v), Some(new_v)) => {
                            if old_v != new_v {
                                diffs.push(FieldDiff {
                                    field: key.clone(),
                                    old_value: Some(old_v.clone()),
                                    new_value: Some(new_v.clone()),
                                    diff_type: DiffType::Modified,
                                });
                            }
                        }
                        _ => {}
                    }
                }
            }
            (None, Some(new_map)) if old.is_null() => {
                for (key, new_v) in new_map {
                    diffs.push(FieldDiff {
                        field: key.clone(),
                        old_value: None,
                        new_value: Some(new_v.clone()),
                        diff_type: DiffType::Added,
                    });
                }
            }
            (Some(old_map), None) if new.is_null() => {
                for (key, old_v) in old_map {
                    diffs.push(FieldDiff {
                        field: key.clone(),
                        old_value: Some(old_v.clone()),
                        new_value: None,
                        diff_type: DiffType::Removed,
                    });
                }
            }
            _ => {}
        }

        diffs
    }

    /// Compare two tables
    pub fn diff_tables(
        old_rows: &[serde_json::Value],
        new_rows: &[serde_json::Value],
        key_field: &str,
    ) -> TableDiff {
        let old_map: HashMap<String, &serde_json::Value> = old_rows
            .iter()
            .filter_map(|r| {
                r.get(key_field)
                    .and_then(|v| v.as_str())
                    .map(|k| (k.to_string(), r))
            })
            .collect();

        let new_map: HashMap<String, &serde_json::Value> = new_rows
            .iter()
            .filter_map(|r| {
                r.get(key_field)
                    .and_then(|v| v.as_str())
                    .map(|k| (k.to_string(), r))
            })
            .collect();

        let all_keys: HashSet<_> = old_map.keys().chain(new_map.keys()).collect();
        let mut row_diffs = Vec::new();
        let mut added = 0;
        let mut removed = 0;
        let mut modified = 0;
        let mut unchanged = 0;

        for key in all_keys {
            match (old_map.get(key), new_map.get(key)) {
                (None, Some(new_row)) => {
                    added += 1;
                    row_diffs.push(RowDiff {
                        key: key.clone(),
                        diff_type: DiffType::Added,
                        fields: Self::diff_rows(&serde_json::Value::Null, new_row),
                    });
                }
                (Some(old_row), None) => {
                    removed += 1;
                    row_diffs.push(RowDiff {
                        key: key.clone(),
                        diff_type: DiffType::Removed,
                        fields: Self::diff_rows(old_row, &serde_json::Value::Null),
                    });
                }
                (Some(old_row), Some(new_row)) => {
                    let field_diffs = Self::diff_rows(old_row, new_row);
                    if field_diffs.is_empty() {
                        unchanged += 1;
                    } else {
                        modified += 1;
                        row_diffs.push(RowDiff {
                            key: key.clone(),
                            diff_type: DiffType::Modified,
                            fields: field_diffs,
                        });
                    }
                }
                _ => {}
            }
        }

        TableDiff {
            added,
            removed,
            modified,
            unchanged,
            rows: row_diffs,
        }
    }

    /// Generate patch from diff
    pub fn generate_patch(diff: &TableDiff, key_field: &str) -> Vec<PatchOperation> {
        let mut ops = Vec::new();

        for row in &diff.rows {
            match row.diff_type {
                DiffType::Added => {
                    let mut values = HashMap::new();
                    for field in &row.fields {
                        if let Some(v) = &field.new_value {
                            values.insert(field.field.clone(), v.clone());
                        }
                    }
                    ops.push(PatchOperation::Insert { values });
                }
                DiffType::Removed => {
                    ops.push(PatchOperation::Delete {
                        key_field: key_field.to_string(),
                        key_value: serde_json::json!(row.key),
                    });
                }
                DiffType::Modified => {
                    let mut updates = HashMap::new();
                    for field in &row.fields {
                        if let Some(v) = &field.new_value {
                            updates.insert(field.field.clone(), v.clone());
                        }
                    }
                    ops.push(PatchOperation::Update {
                        key_field: key_field.to_string(),
                        key_value: serde_json::json!(row.key),
                        updates,
                    });
                }
                _ => {}
            }
        }

        ops
    }
}

/// Patch operation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PatchOperation {
    Insert {
        values: HashMap<String, serde_json::Value>,
    },
    Update {
        key_field: String,
        key_value: serde_json::Value,
        updates: HashMap<String, serde_json::Value>,
    },
    Delete {
        key_field: String,
        key_value: serde_json::Value,
    },
}

/// Apply a sequence of patch operations to a slice of JSON row objects.
pub fn apply_patch(
    base_rows: &[serde_json::Value],
    patch: &[PatchOperation],
) -> Result<Vec<serde_json::Value>, String> {
    let mut rows = base_rows.to_vec();

    for op in patch {
        match op {
            PatchOperation::Insert { values } => {
                let map: serde_json::Map<String, serde_json::Value> = values
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                rows.push(serde_json::Value::Object(map));
            }
            PatchOperation::Update {
                key_field,
                key_value,
                updates,
            } => {
                let row = rows
                    .iter_mut()
                    .find(|r| r.get(key_field) == Some(key_value))
                    .ok_or_else(|| {
                        format!(
                            "Cannot update missing row where {} = {}",
                            key_field, key_value
                        )
                    })?;
                let obj = row.as_object_mut().ok_or_else(|| {
                    format!(
                        "Row where {} = {} is not a JSON object",
                        key_field, key_value
                    )
                })?;
                for (k, v) in updates {
                    obj.insert(k.clone(), v.clone());
                }
            }
            PatchOperation::Delete {
                key_field,
                key_value,
            } => {
                let pos = rows
                    .iter()
                    .position(|r| r.get(key_field) == Some(key_value))
                    .ok_or_else(|| {
                        format!(
                            "Cannot delete missing row where {} = {}",
                            key_field, key_value
                        )
                    })?;
                rows.remove(pos);
            }
        }
    }

    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_diff_rows() {
        let old = serde_json::json!({"name": "John", "age": 30});
        let new = serde_json::json!({"name": "John", "age": 31, "city": "NYC"});

        let diffs = Differ::diff_rows(&old, &new);
        assert_eq!(diffs.len(), 2); // age modified, city added
    }

    #[test]
    fn test_diff_tables() {
        let old = vec![
            serde_json::json!({"id": "1", "name": "John"}),
            serde_json::json!({"id": "2", "name": "Jane"}),
        ];
        let new = vec![
            serde_json::json!({"id": "1", "name": "Johnny"}),
            serde_json::json!({"id": "3", "name": "Bob"}),
        ];

        let diff = Differ::diff_tables(&old, &new, "id");
        assert_eq!(diff.added, 1);
        assert_eq!(diff.removed, 1);
        assert_eq!(diff.modified, 1);
    }

    #[test]
    fn test_diff_and_apply_patch_roundtrip() {
        let base_rows = vec![
            serde_json::json!({"id": "1", "name": "Alice", "role": "user"}),
            serde_json::json!({"id": "2", "name": "Bob", "role": "user"}),
            serde_json::json!({"id": "3", "name": "Carol", "role": "admin"}),
        ];
        let target_rows = vec![
            serde_json::json!({"id": "1", "name": "Alice", "role": "editor"}),
            serde_json::json!({"id": "3", "name": "Carol", "role": "admin"}),
            serde_json::json!({"id": "4", "name": "Dave", "role": "viewer"}),
        ];

        let diff = Differ::diff_tables(&base_rows, &target_rows, "id");
        assert_eq!(diff.added, 1);
        assert_eq!(diff.removed, 1);
        assert_eq!(diff.modified, 1);
        assert_eq!(diff.unchanged, 1);

        let patch = Differ::generate_patch(&diff, "id");
        let patched = apply_patch(&base_rows, &patch).expect("apply_patch should succeed");

        let to_map = |rows: &[serde_json::Value]| -> HashMap<String, serde_json::Value> {
            rows.iter()
                .map(|r| (r["id"].as_str().unwrap().to_string(), r.clone()))
                .collect()
        };
        assert_eq!(to_map(&patched), to_map(&target_rows));

        // Missing target key produces an error for Update and Delete
        let bad_update = vec![PatchOperation::Update {
            key_field: "id".to_string(),
            key_value: serde_json::json!("999"),
            updates: HashMap::new(),
        }];
        assert!(apply_patch(&base_rows, &bad_update).is_err());

        let bad_delete = vec![PatchOperation::Delete {
            key_field: "id".to_string(),
            key_value: serde_json::json!("999"),
        }];
        assert!(apply_patch(&base_rows, &bad_delete).is_err());
    }
}
