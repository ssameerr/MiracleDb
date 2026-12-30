//! Backup Module - Point-in-Time Recovery and Snapshots
//!
//! Provides comprehensive backup and restore capabilities:
//! - Full and incremental backups
//! - Cloud storage backends (S3, GCS, Azure, Local)
//! - Automated scheduling with cron expressions
//! - Point-in-time recovery (PITR)
//! - Backup verification and validation
//! - Compression and encryption support

pub mod scheduler;
pub mod storage;

pub use scheduler::*;
pub use storage::*;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Backup metadata
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupMetadata {
    pub id: String,
    pub backup_type: BackupType,
    pub created_at: DateTime<Utc>,
    pub size_bytes: u64,
    pub tables: Vec<String>,
    pub version: u64,
    pub compressed: bool,
    pub checksum: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum BackupType {
    Full,
    Incremental,
    Snapshot,
}

/// Restore point for PITR
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RestorePoint {
    pub timestamp: DateTime<Utc>,
    pub backup_id: String,
    pub wal_position: u64,
}

/// Backup manager
pub struct BackupManager {
    backup_dir: PathBuf,
    metadata: tokio::sync::RwLock<HashMap<String, BackupMetadata>>,
}

impl BackupManager {
    pub fn new(backup_dir: &str) -> Self {
        Self {
            backup_dir: PathBuf::from(backup_dir),
            metadata: tokio::sync::RwLock::new(HashMap::new()),
        }
    }

    /// Create a full backup
    pub async fn create_full_backup(
        &self,
        data_dir: &str,
        tables: Vec<String>,
    ) -> Result<BackupMetadata, String> {
        let backup_id = uuid::Uuid::new_v4().to_string();
        let backup_path = self.backup_dir.join(&backup_id);

        fs::create_dir_all(&backup_path)
            .await
            .map_err(|e| format!("Failed to create backup dir: {}", e))?;

        let mut total_size = 0u64;
        let mut manifest: HashMap<String, String> = HashMap::new();

        // Copy table data
        for table in &tables {
            let src = PathBuf::from(data_dir).join(table);
            let dst = backup_path.join(table);

            if src.exists() {
                let data = fs::read(&src)
                    .await
                    .map_err(|e| format!("Failed to read table {}: {}", table, e))?;

                let uncompressed_hash = format!("{:x}", sha2::Sha256::digest(&data));

                // Compress with zstd
                let compressed = zstd::encode_all(data.as_slice(), 3)
                    .map_err(|e| format!("Compression failed: {}", e))?;

                fs::write(&dst, &compressed)
                    .await
                    .map_err(|e| format!("Failed to write backup: {}", e))?;

                manifest.insert(table.clone(), uncompressed_hash);
                total_size += compressed.len() as u64;
            }
        }

        // Write uncompressed content manifest
        let manifest_path = backup_path.join("manifest.json");
        let manifest_json = serde_json::to_string_pretty(&manifest)
            .map_err(|e| format!("Failed to serialize manifest: {}", e))?;
        fs::write(&manifest_path, manifest_json)
            .await
            .map_err(|e| format!("Failed to write manifest: {}", e))?;

        // Calculate real content checksum over sorted compressed backup files
        let checksum = compute_backup_checksum(&backup_path, &tables).await?;

        let metadata = BackupMetadata {
            id: backup_id.clone(),
            backup_type: BackupType::Full,
            created_at: Utc::now(),
            size_bytes: total_size,
            tables,
            version: 1,
            compressed: true,
            checksum,
        };

        // Save metadata
        let metadata_path = backup_path.join("metadata.json");
        let metadata_json = serde_json::to_string_pretty(&metadata)
            .map_err(|e| format!("Failed to serialize metadata: {}", e))?;
        fs::write(&metadata_path, metadata_json)
            .await
            .map_err(|e| format!("Failed to write metadata: {}", e))?;

        let mut meta_store = self.metadata.write().await;
        meta_store.insert(backup_id.clone(), metadata.clone());

        Ok(metadata)
    }

    /// Create incremental backup
    pub async fn create_incremental_backup(
        &self,
        base_backup_id: &str,
        data_dir: &str,
    ) -> Result<BackupMetadata, String> {
        let (base_tables, base_version) = {
            let meta_store = self.metadata.read().await;
            let base_backup = meta_store
                .get(base_backup_id)
                .ok_or("Base backup not found")?;
            (base_backup.tables.clone(), base_backup.version)
        };

        let base_manifest_path = self.backup_dir.join(base_backup_id).join("manifest.json");
        let base_manifest: HashMap<String, String> = if base_manifest_path.exists() {
            let raw = fs::read_to_string(&base_manifest_path)
                .await
                .map_err(|e| format!("Failed to read base manifest: {}", e))?;
            serde_json::from_str(&raw)
                .map_err(|e| format!("Failed to parse base manifest: {}", e))?
        } else {
            HashMap::new()
        };

        let backup_id = uuid::Uuid::new_v4().to_string();
        let backup_path = self.backup_dir.join(&backup_id);

        fs::create_dir_all(&backup_path)
            .await
            .map_err(|e| format!("Failed to create backup dir: {}", e))?;

        let mut total_size = 0u64;
        let mut new_manifest: HashMap<String, String> = HashMap::new();

        for table in &base_tables {
            let src = PathBuf::from(data_dir).join(table);
            let dst = backup_path.join(table);

            if src.exists() {
                let data = fs::read(&src)
                    .await
                    .map_err(|e| format!("Failed to read: {}", e))?;

                let uncompressed_hash = format!("{:x}", sha2::Sha256::digest(&data));
                let unchanged = base_manifest
                    .get(table)
                    .map(|prev| prev.as_str() == uncompressed_hash.as_str())
                    .unwrap_or(false);

                new_manifest.insert(table.clone(), uncompressed_hash);

                if unchanged {
                    continue;
                }

                let compressed = zstd::encode_all(data.as_slice(), 3)
                    .map_err(|e| format!("Compression failed: {}", e))?;

                fs::write(&dst, &compressed)
                    .await
                    .map_err(|e| format!("Failed to write: {}", e))?;

                total_size += compressed.len() as u64;
            }
        }

        // Write updated full manifest and parent reference
        let manifest_path = backup_path.join("manifest.json");
        let manifest_json = serde_json::to_string_pretty(&new_manifest)
            .map_err(|e| format!("Failed to serialize manifest: {}", e))?;
        fs::write(&manifest_path, manifest_json)
            .await
            .map_err(|e| format!("Failed to write manifest: {}", e))?;

        let base_ref_path = backup_path.join("base_backup.txt");
        fs::write(&base_ref_path, base_backup_id)
            .await
            .map_err(|e| format!("Failed to write base backup ref: {}", e))?;

        // Calculate real content checksum over sorted compressed backup files
        let checksum = compute_backup_checksum(&backup_path, &base_tables).await?;

        let metadata = BackupMetadata {
            id: backup_id.clone(),
            backup_type: BackupType::Incremental,
            created_at: Utc::now(),
            size_bytes: total_size,
            tables: base_tables,
            version: base_version + 1,
            compressed: true,
            checksum,
        };

        // Save metadata
        let metadata_path = backup_path.join("metadata.json");
        let metadata_json = serde_json::to_string_pretty(&metadata)
            .map_err(|e| format!("Failed to serialize metadata: {}", e))?;
        fs::write(&metadata_path, metadata_json)
            .await
            .map_err(|e| format!("Failed to write metadata: {}", e))?;

        let mut meta_store = self.metadata.write().await;
        meta_store.insert(backup_id, metadata.clone());

        Ok(metadata)
    }

    /// Restore from backup
    pub async fn restore(&self, backup_id: &str, target_dir: &str) -> Result<(), String> {
        let metadata = {
            let meta_store = self.metadata.read().await;
            meta_store.get(backup_id).cloned().ok_or("Backup not found")?
        };

        let backup_path = self.backup_dir.join(backup_id);
        let target_path = PathBuf::from(target_dir);

        fs::create_dir_all(&target_path)
            .await
            .map_err(|e| format!("Failed to create target dir: {}", e))?;

        for table in &metadata.tables {
            let mut src = backup_path.join(table);

            // For incremental backups, walk base_backup.txt chain for unchanged tables
            if !src.exists() && matches!(metadata.backup_type, BackupType::Incremental) {
                let mut current_id = backup_id.to_string();
                let mut visited = std::collections::HashSet::new();
                visited.insert(current_id.clone());

                while !src.exists() {
                    let base_ref = self.backup_dir.join(&current_id).join("base_backup.txt");
                    if !base_ref.exists() {
                        break;
                    }
                    let parent_id = fs::read_to_string(&base_ref)
                        .await
                        .map_err(|e| format!("Failed to read base backup ref: {}", e))?
                        .trim()
                        .to_string();
                    if parent_id.is_empty() || !visited.insert(parent_id.clone()) {
                        break;
                    }
                    src = self.backup_dir.join(&parent_id).join(table);
                    current_id = parent_id;
                }
            }

            let dst = target_path.join(table);

            if src.exists() {
                let compressed = fs::read(&src)
                    .await
                    .map_err(|e| format!("Failed to read backup: {}", e))?;

                // Decompress
                let data = zstd::decode_all(compressed.as_slice())
                    .map_err(|e| format!("Decompression failed: {}", e))?;

                fs::write(&dst, &data)
                    .await
                    .map_err(|e| format!("Failed to write: {}", e))?;
            }
        }

        Ok(())
    }

    /// List all backups
    pub async fn list_backups(&self) -> Vec<BackupMetadata> {
        let meta_store = self.metadata.read().await;
        meta_store.values().cloned().collect()
    }

    /// Delete a backup
    pub async fn delete_backup(&self, backup_id: &str) -> Result<(), String> {
        let backup_path = self.backup_dir.join(backup_id);

        if backup_path.exists() {
            fs::remove_dir_all(&backup_path)
                .await
                .map_err(|e| format!("Failed to delete backup: {}", e))?;
        }

        let mut meta_store = self.metadata.write().await;
        meta_store.remove(backup_id);

        Ok(())
    }

    /// Verify backup integrity
    pub async fn verify_backup(&self, backup_id: &str) -> Result<bool, String> {
        let metadata = {
            let meta_store = self.metadata.read().await;
            meta_store.get(backup_id).cloned().ok_or("Backup not found")?
        };

        let backup_path = self.backup_dir.join(backup_id);

        // Verify real content checksum over sorted compressed backup files
        let actual_checksum = compute_backup_checksum(&backup_path, &metadata.tables).await?;
        if actual_checksum != metadata.checksum {
            return Ok(false);
        }

        let manifest_path = backup_path.join("manifest.json");
        let manifest: Option<HashMap<String, String>> = if manifest_path.exists() {
            let raw = fs::read_to_string(&manifest_path)
                .await
                .map_err(|e| format!("Failed to read manifest: {}", e))?;
            serde_json::from_str(&raw).ok()
        } else {
            None
        };

        for table in &metadata.tables {
            let file_path = backup_path.join(table);
            if !file_path.exists() {
                if matches!(metadata.backup_type, BackupType::Incremental) {
                    continue;
                }
                if let Some(ref m) = manifest {
                    if !m.contains_key(table) {
                        continue;
                    }
                }
                return Ok(false);
            }

            // Verify decompression works
            let compressed = fs::read(&file_path)
                .await
                .map_err(|e| format!("Read failed: {}", e))?;

            if zstd::decode_all(compressed.as_slice()).is_err() {
                return Ok(false);
            }
        }

        Ok(true)
    }
}

/// Compute SHA-256 hex digest over sorted compressed backup files (name + NUL + bytes).
async fn compute_backup_checksum(backup_path: &Path, tables: &[String]) -> Result<String, String> {
    let mut sorted_tables = tables.to_vec();
    sorted_tables.sort();
    sorted_tables.dedup();

    let mut hasher = sha2::Sha256::new();
    for table in &sorted_tables {
        let file_path = backup_path.join(table);
        if file_path.exists() {
            let compressed = fs::read(&file_path)
                .await
                .map_err(|e| format!("Failed to read backup file {}: {}", table, e))?;
            hasher.update(table.as_bytes());
            hasher.update([0u8]);
            hasher.update(&compressed);
        }
    }

    Ok(format!("{:x}", hasher.finalize()))
}

impl Default for BackupManager {
    fn default() -> Self {
        Self::new("./backups")
    }
}

use sha2::Digest;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_full_backup_checksum_reflects_content_and_verify_catches_tampering() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        let backup_dir = tmp.path().join("backups");
        fs::create_dir_all(&data_dir).await.unwrap();

        fs::write(data_dir.join("t1.dat"), b"hello world table 1")
            .await
            .unwrap();
        fs::write(data_dir.join("t2.dat"), b"hello world table 2")
            .await
            .unwrap();

        let mgr = BackupManager::new(backup_dir.to_str().unwrap());
        let tables = vec!["t2.dat".to_string(), "t1.dat".to_string()];

        let full1 = mgr
            .create_full_backup(data_dir.to_str().unwrap(), tables.clone())
            .await
            .unwrap();
        let full2 = mgr
            .create_full_backup(data_dir.to_str().unwrap(), tables.clone())
            .await
            .unwrap();

        let id_hash = format!("{:x}", sha2::Sha256::digest(full1.id.as_bytes()));
        assert_ne!(full1.checksum, id_hash);
        assert_eq!(full1.checksum, full2.checksum);
        assert!(mgr.verify_backup(&full1.id).await.unwrap());

        // Changing data changes checksum
        fs::write(data_dir.join("t1.dat"), b"modified table 1")
            .await
            .unwrap();
        let full3 = mgr
            .create_full_backup(data_dir.to_str().unwrap(), tables)
            .await
            .unwrap();
        assert_ne!(full3.checksum, full1.checksum);

        // Tampering with a compressed backup file fails verification
        let tampered_path = backup_dir.join(&full1.id).join("t1.dat");
        let mut bytes = fs::read(&tampered_path).await.unwrap();
        bytes[0] ^= 0xFF;
        fs::write(&tampered_path, bytes).await.unwrap();
        assert!(!mgr.verify_backup(&full1.id).await.unwrap());
    }

    #[tokio::test]
    async fn test_incremental_backup_skips_unchanged_tables_and_restores() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        let backup_dir = tmp.path().join("backups");
        let restore_dir = tmp.path().join("restore");
        fs::create_dir_all(&data_dir).await.unwrap();

        let t1_v1: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();
        let t2_v1: Vec<u8> = (0..4096).map(|i| ((i * 7) % 251) as u8).collect();
        fs::write(data_dir.join("t1.dat"), &t1_v1).await.unwrap();
        fs::write(data_dir.join("t2.dat"), &t2_v1).await.unwrap();

        let mgr = BackupManager::new(backup_dir.to_str().unwrap());
        let full = mgr
            .create_full_backup(
                data_dir.to_str().unwrap(),
                vec!["t1.dat".to_string(), "t2.dat".to_string()],
            )
            .await
            .unwrap();

        // No changes -> incremental backup writes 0 bytes of table data
        let inc_empty = mgr
            .create_incremental_backup(&full.id, data_dir.to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(inc_empty.size_bytes, 0);
        assert!(mgr.verify_backup(&inc_empty.id).await.unwrap());
        assert!(!backup_dir.join(&inc_empty.id).join("t1.dat").exists());
        assert!(!backup_dir.join(&inc_empty.id).join("t2.dat").exists());

        // Change only t1.dat -> only t1.dat is copied/compressed
        let t1_v2: Vec<u8> = (0..4096).map(|i| ((i + 42) % 251) as u8).collect();
        fs::write(data_dir.join("t1.dat"), &t1_v2).await.unwrap();

        let inc_one = mgr
            .create_incremental_backup(&inc_empty.id, data_dir.to_str().unwrap())
            .await
            .unwrap();
        assert!(inc_one.size_bytes > 0);
        assert!(inc_one.size_bytes < full.size_bytes);
        assert!(backup_dir.join(&inc_one.id).join("t1.dat").exists());
        assert!(!backup_dir.join(&inc_one.id).join("t2.dat").exists());
        assert!(mgr.verify_backup(&inc_one.id).await.unwrap());

        // Restore from incremental backup recovers both changed and unchanged tables
        mgr.restore(&inc_one.id, restore_dir.to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(fs::read(restore_dir.join("t1.dat")).await.unwrap(), t1_v2);
        assert_eq!(fs::read(restore_dir.join("t2.dat")).await.unwrap(), t2_v1);

        // Tampering with incremental backup file fails verification
        let inc_file = backup_dir.join(&inc_one.id).join("t1.dat");
        let mut bytes = fs::read(&inc_file).await.unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        fs::write(&inc_file, bytes).await.unwrap();
        assert!(!mgr.verify_backup(&inc_one.id).await.unwrap());
    }
}
