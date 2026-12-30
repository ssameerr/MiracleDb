//! Snapshot Module - Point-in-time database snapshots

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use tokio::sync::RwLock;

/// Snapshot metadata
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SnapshotMetadata {
    pub id: String,
    pub name: String,
    pub created_at: i64,
    pub size_bytes: u64,
    pub tables: Vec<String>,
    pub lsn: u64, // Log sequence number
    pub checksum: String,
}

/// Snapshot status
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum SnapshotStatus {
    Creating,
    Ready,
    Restoring,
    Failed(String),
    Deleted,
}

/// Snapshot entry
#[derive(Clone, Debug)]
pub struct Snapshot {
    pub metadata: SnapshotMetadata,
    pub status: SnapshotStatus,
    pub path: String,
}

/// Snapshot manager
pub struct SnapshotManager {
    snapshots: RwLock<HashMap<String, Snapshot>>,
    base_path: String,
    max_snapshots: usize,
}

impl SnapshotManager {
    pub fn new(base_path: &str, max_snapshots: usize) -> Self {
        Self {
            snapshots: RwLock::new(HashMap::new()),
            base_path: base_path.to_string(),
            max_snapshots,
        }
    }

    /// Create a new snapshot
    pub async fn create(
        &self,
        name: &str,
        tables: Vec<String>,
    ) -> Result<SnapshotMetadata, String> {
        let id = uuid::Uuid::new_v4().to_string();
        let now = chrono::Utc::now().timestamp();
        let snapshot_path = format!("{}/{}", self.base_path, id);

        // Create snapshot directory
        tokio::fs::create_dir_all(&snapshot_path)
            .await
            .map_err(|e| format!("Failed to create snapshot directory: {}", e))?;

        // Record initial metadata
        let metadata = SnapshotMetadata {
            id: id.clone(),
            name: name.to_string(),
            created_at: now,
            size_bytes: 0,
            tables: tables.clone(),
            lsn: 0, // Would get from WAL
            checksum: String::new(),
        };

        let snapshot = Snapshot {
            metadata: metadata.clone(),
            status: SnapshotStatus::Creating,
            path: snapshot_path.clone(),
        };

        let mut snapshots = self.snapshots.write().await;
        snapshots.insert(id.clone(), snapshot);
        drop(snapshots);

        // In production: would copy data files, create hard links, or use copy-on-write
        // For each table in tables:
        //   - Copy table data file
        //   - Copy index files
        //   - Copy metadata

        // Update to ready status with real checksum and size
        let size_bytes = dir_size_bytes(Path::new(&snapshot_path));
        let checksum = self.calculate_checksum(&snapshot_path).await;
        let final_metadata = {
            let mut snapshots = self.snapshots.write().await;
            if let Some(snapshot) = snapshots.get_mut(&id) {
                snapshot.status = SnapshotStatus::Ready;
                snapshot.metadata.size_bytes = size_bytes;
                snapshot.metadata.checksum = checksum;
                snapshot.metadata.clone()
            } else {
                metadata
            }
        };

        // Enforce max snapshots
        self.cleanup_old_snapshots().await;

        Ok(final_metadata)
    }

    /// Create a snapshot by recursively copying all files from `source_dir`.
    pub async fn create_from_dir(
        &self,
        name: &str,
        source_dir: &Path,
        tables: Vec<String>,
    ) -> Result<SnapshotMetadata, String> {
        if !source_dir.is_dir() {
            return Err(format!(
                "Source path is not a directory: {}",
                source_dir.display()
            ));
        }

        let id = uuid::Uuid::new_v4().to_string();
        let now = chrono::Utc::now().timestamp();
        let snapshot_path = format!("{}/{}", self.base_path, id);
        let src = source_dir.to_path_buf();
        let dst = PathBuf::from(&snapshot_path);

        let metadata = SnapshotMetadata {
            id: id.clone(),
            name: name.to_string(),
            created_at: now,
            size_bytes: 0,
            tables,
            lsn: 0,
            checksum: String::new(),
        };

        {
            let mut snapshots = self.snapshots.write().await;
            snapshots.insert(
                id.clone(),
                Snapshot {
                    metadata: metadata.clone(),
                    status: SnapshotStatus::Creating,
                    path: snapshot_path.clone(),
                },
            );
        }

        let copy_result = tokio::task::spawn_blocking(move || {
            copy_dir_recursive(&src, &dst)?;
            let size = dir_size_bytes(&dst);
            let checksum = compute_dir_checksum(&dst)?;
            Ok::<(u64, String), String>((size, checksum))
        })
        .await
        .map_err(|e| format!("Snapshot copy task failed: {}", e))?;

        let (size_bytes, checksum) = match copy_result {
            Ok(v) => v,
            Err(e) => {
                let mut snapshots = self.snapshots.write().await;
                snapshots.remove(&id);
                let _ = tokio::fs::remove_dir_all(&snapshot_path).await;
                return Err(e);
            }
        };

        let final_metadata = {
            let mut snapshots = self.snapshots.write().await;
            if let Some(snapshot) = snapshots.get_mut(&id) {
                snapshot.status = SnapshotStatus::Ready;
                snapshot.metadata.size_bytes = size_bytes;
                snapshot.metadata.checksum = checksum;
                snapshot.metadata.clone()
            } else {
                metadata
            }
        };

        self.cleanup_old_snapshots().await;

        Ok(final_metadata)
    }

    /// Restore snapshot files to `target_dir` after verifying snapshot integrity.
    pub async fn restore_to_dir(
        &self,
        snapshot_id: &str,
        target_dir: &Path,
    ) -> Result<(), String> {
        let (snapshot_path, expected_checksum) = {
            let mut snapshots = self.snapshots.write().await;
            let snapshot = snapshots.get_mut(snapshot_id).ok_or("Snapshot not found")?;
            if !matches!(snapshot.status, SnapshotStatus::Ready) {
                return Err("Snapshot is not ready".to_string());
            }
            snapshot.status = SnapshotStatus::Restoring;
            (snapshot.path.clone(), snapshot.metadata.checksum.clone())
        };

        let src = PathBuf::from(&snapshot_path);
        let dst = target_dir.to_path_buf();

        let restore_result = tokio::task::spawn_blocking(move || {
            let actual_checksum = compute_dir_checksum(&src)?;
            if actual_checksum != expected_checksum {
                return Err(format!(
                    "Snapshot checksum mismatch: expected {}, got {}",
                    expected_checksum, actual_checksum
                ));
            }
            copy_dir_recursive(&src, &dst)
        })
        .await
        .map_err(|e| format!("Snapshot restore task failed: {}", e))?;

        let mut snapshots = self.snapshots.write().await;
        if let Some(snapshot) = snapshots.get_mut(snapshot_id) {
            snapshot.status = SnapshotStatus::Ready;
        }

        restore_result
    }

    /// Restore from a snapshot
    pub async fn restore(&self, snapshot_id: &str) -> Result<(), String> {
        let mut snapshots = self.snapshots.write().await;
        let snapshot = snapshots.get_mut(snapshot_id).ok_or("Snapshot not found")?;

        if !matches!(snapshot.status, SnapshotStatus::Ready) {
            return Err("Snapshot is not ready".to_string());
        }

        snapshot.status = SnapshotStatus::Restoring;
        drop(snapshots);

        // In production: would restore data files from snapshot
        // - Stop query processing
        // - Copy files from snapshot to data directory
        // - Rebuild indexes if needed
        // - Resume query processing

        let mut snapshots = self.snapshots.write().await;
        if let Some(snapshot) = snapshots.get_mut(snapshot_id) {
            snapshot.status = SnapshotStatus::Ready;
        }

        Ok(())
    }

    /// Delete a snapshot
    pub async fn delete(&self, snapshot_id: &str) -> Result<(), String> {
        let mut snapshots = self.snapshots.write().await;
        let snapshot = snapshots.remove(snapshot_id).ok_or("Snapshot not found")?;

        // Delete snapshot files
        tokio::fs::remove_dir_all(&snapshot.path)
            .await
            .map_err(|e| format!("Failed to delete snapshot: {}", e))?;

        Ok(())
    }

    /// List all snapshots
    pub async fn list(&self) -> Vec<SnapshotMetadata> {
        let snapshots = self.snapshots.read().await;
        snapshots
            .values()
            .filter(|s| matches!(s.status, SnapshotStatus::Ready))
            .map(|s| s.metadata.clone())
            .collect()
    }

    /// Get snapshot by ID
    pub async fn get(&self, snapshot_id: &str) -> Option<Snapshot> {
        let snapshots = self.snapshots.read().await;
        snapshots.get(snapshot_id).cloned()
    }

    /// Verify snapshot integrity
    pub async fn verify(&self, snapshot_id: &str) -> Result<bool, String> {
        let (path, expected_checksum) = {
            let snapshots = self.snapshots.read().await;
            let snapshot = snapshots.get(snapshot_id).ok_or("Snapshot not found")?;
            (snapshot.path.clone(), snapshot.metadata.checksum.clone())
        };

        let current_checksum = self.calculate_checksum(&path).await;
        Ok(!current_checksum.is_empty() && current_checksum == expected_checksum)
    }

    async fn calculate_checksum(&self, path: &str) -> String {
        let path_buf = PathBuf::from(path);
        tokio::task::spawn_blocking(move || compute_dir_checksum(&path_buf).unwrap_or_default())
            .await
            .unwrap_or_default()
    }

    async fn cleanup_old_snapshots(&self) {
        let mut snapshots = self.snapshots.write().await;

        if snapshots.len() <= self.max_snapshots {
            return;
        }

        // Find oldest snapshots to delete
        let mut by_time: Vec<_> = snapshots
            .iter()
            .map(|(id, s)| (id.clone(), s.metadata.created_at))
            .collect();
        by_time.sort_by_key(|(_, t)| *t);

        let to_remove = snapshots.len() - self.max_snapshots;
        for (id, _) in by_time.into_iter().take(to_remove) {
            if let Some(snapshot) = snapshots.remove(&id) {
                let _ = tokio::fs::remove_dir_all(&snapshot.path).await;
            }
        }
    }
}

impl Default for SnapshotManager {
    fn default() -> Self {
        Self::new("./snapshots", 10)
    }
}

fn dir_size_bytes(path: &Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_dir() {
                stack.push(entry.path());
            } else if ft.is_file() {
                if let Ok(meta) = entry.metadata() {
                    total = total.saturating_add(meta.len());
                }
            }
        }
    }
    total
}

fn collect_files_sorted(root: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    if !root.is_dir() {
        return Err(format!("Snapshot path is not a directory: {}", root.display()));
    }
    let mut files = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = std::fs::read_dir(&dir)
            .map_err(|e| format!("Failed to read directory {}: {}", dir.display(), e))?;
        for entry in entries {
            let entry = entry
                .map_err(|e| format!("Failed to read entry in {}: {}", dir.display(), e))?;
            let entry_path = entry.path();
            let ft = entry
                .file_type()
                .map_err(|e| format!("Failed to get file type for {}: {}", entry_path.display(), e))?;
            if ft.is_dir() {
                stack.push(entry_path);
            } else if ft.is_file() {
                let rel = entry_path
                    .strip_prefix(root)
                    .map_err(|e| format!("Failed to compute relative path: {}", e))?;
                let normalized = rel
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                files.push((normalized, entry_path));
            }
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(files)
}

fn compute_dir_checksum(root: &Path) -> Result<String, String> {
    let files = collect_files_sorted(root)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 65536];
    for (rel_path, full_path) in files {
        hasher.update(rel_path.as_bytes());
        hasher.update([0u8]);
        let mut file = std::fs::File::open(&full_path)
            .map_err(|e| format!("Failed to open {}: {}", full_path.display(), e))?;
        loop {
            let n = file
                .read(&mut buf)
                .map_err(|e| format!("Failed to read {}: {}", full_path.display(), e))?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<(), String> {
    if !src.is_dir() {
        return Err(format!("Source path is not a directory: {}", src.display()));
    }
    std::fs::create_dir_all(dst)
        .map_err(|e| format!("Failed to create directory {}: {}", dst.display(), e))?;
    let entries = std::fs::read_dir(src)
        .map_err(|e| format!("Failed to read directory {}: {}", src.display(), e))?;
    for entry in entries {
        let entry =
            entry.map_err(|e| format!("Failed to read entry in {}: {}", src.display(), e))?;
        let entry_path = entry.path();
        let target_path = dst.join(entry.file_name());
        let ft = entry
            .file_type()
            .map_err(|e| format!("Failed to get file type for {}: {}", entry_path.display(), e))?;
        if ft.is_dir() {
            copy_dir_recursive(&entry_path, &target_path)?;
        } else if ft.is_file() {
            std::fs::copy(&entry_path, &target_path).map_err(|e| {
                format!(
                    "Failed to copy {} to {}: {}",
                    entry_path.display(),
                    target_path.display(),
                    e
                )
            })?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_checksum_changes_on_file_modification() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("data.bin");
        std::fs::write(&file_path, b"version-1").unwrap();

        let mgr = SnapshotManager::new(dir.path().to_str().unwrap(), 5);
        let h1 = mgr.calculate_checksum(dir.path().to_str().unwrap()).await;
        assert!(!h1.is_empty());

        std::fs::write(&file_path, b"version-2").unwrap();
        let h2 = mgr.calculate_checksum(dir.path().to_str().unwrap()).await;
        assert_ne!(h1, h2);
    }

    #[tokio::test]
    async fn test_create_from_dir_verify_tamper_and_restore() {
        let src_dir = tempfile::tempdir().unwrap();
        let snap_root = tempfile::tempdir().unwrap();
        let restore_dir = tempfile::tempdir().unwrap();

        std::fs::create_dir_all(src_dir.path().join("nested")).unwrap();
        std::fs::write(src_dir.path().join("table.parquet"), b"alpha-data").unwrap();
        std::fs::write(src_dir.path().join("nested").join("idx.bin"), b"index-123").unwrap();

        let mgr = SnapshotManager::new(snap_root.path().to_str().unwrap(), 5);
        let meta = mgr
            .create_from_dir("snap1", src_dir.path(), vec!["users".to_string()])
            .await
            .unwrap();

        assert!(!meta.checksum.is_empty());
        assert_eq!(meta.size_bytes, (b"alpha-data".len() + b"index-123".len()) as u64);
        assert!(mgr.verify(&meta.id).await.unwrap());

        // Clean restore restores exact contents
        mgr.restore_to_dir(&meta.id, restore_dir.path())
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(restore_dir.path().join("table.parquet")).unwrap(),
            b"alpha-data"
        );
        assert_eq!(
            std::fs::read(restore_dir.path().join("nested").join("idx.bin")).unwrap(),
            b"index-123"
        );

        // Tamper with snapshot file
        let snap = mgr.get(&meta.id).await.unwrap();
        std::fs::write(Path::new(&snap.path).join("table.parquet"), b"corrupted!").unwrap();

        assert!(!mgr.verify(&meta.id).await.unwrap());
        let tampered_restore_dir = tempfile::tempdir().unwrap();
        assert!(mgr
            .restore_to_dir(&meta.id, tampered_restore_dir.path())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn test_create_returns_computed_checksum_and_size() {
        let snap_root = tempfile::tempdir().unwrap();
        let mgr = SnapshotManager::new(snap_root.path().to_str().unwrap(), 5);
        let meta = mgr.create("empty", vec![]).await.unwrap();
        assert!(!meta.checksum.is_empty());
        assert_eq!(meta.size_bytes, 0);
        assert!(mgr.verify(&meta.id).await.unwrap());
    }
}
