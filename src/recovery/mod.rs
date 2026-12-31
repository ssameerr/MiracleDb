//! Recovery Module - Database recovery and point-in-time recovery
//!
//! Includes:
//! - Database recovery (archive, crash, standby)
//! - Shamir secret sharing for key recovery

pub mod backup;
pub mod shamir;
pub use backup::{BackupManager, Snapshot};

pub use shamir::{
    EncryptedShare, Guardian, KeyRecoverySession, RecoveryShare, ShamirError, ShamirRecovery,
    SocialRecoveryConfig,
};

use crate::wal::{WalManager, WalRecordType};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::PathBuf;
use tokio::sync::RwLock;

/// Recovery state
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub enum RecoveryState {
    #[default]
    NotInRecovery,
    InArchiveRecovery,
    InCrashRecovery,
    InStandbyMode,
}

/// Recovery target type
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RecoveryTarget {
    Immediate,
    Time(i64),
    Xid(u64),
    Lsn(u64),
    Name(String),
}

/// Recovery configuration
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecoveryConfig {
    pub restore_command: Option<String>,
    pub archive_cleanup_command: Option<String>,
    pub recovery_target: Option<RecoveryTarget>,
    pub recovery_target_timeline: TimelineTarget,
    pub recovery_target_inclusive: bool,
    pub recovery_target_action: RecoveryTargetAction,
    pub standby_mode: bool,
    pub primary_conninfo: Option<String>,
    pub primary_slot_name: Option<String>,
    pub trigger_file: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub enum TimelineTarget {
    #[default]
    Latest,
    Current,
    Specific(u32),
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub enum RecoveryTargetAction {
    #[default]
    Pause,
    Promote,
    Shutdown,
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            restore_command: None,
            archive_cleanup_command: None,
            recovery_target: None,
            recovery_target_timeline: TimelineTarget::default(),
            recovery_target_inclusive: true,
            recovery_target_action: RecoveryTargetAction::default(),
            standby_mode: false,
            primary_conninfo: None,
            primary_slot_name: None,
            trigger_file: None,
        }
    }
}

/// Recovery progress
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RecoveryProgress {
    pub state: RecoveryState,
    pub started_at: Option<i64>,
    pub current_lsn: u64,
    pub target_lsn: Option<u64>,
    pub replayed_lsn: u64,
    pub received_lsn: u64,
    pub latest_checkpoint_lsn: u64,
    pub recovery_percentage: Option<f64>,
}

/// Recovery manager
pub struct RecoveryManager {
    state: RwLock<RecoveryState>,
    config: RwLock<RecoveryConfig>,
    progress: RwLock<RecoveryProgress>,
}

impl RecoveryManager {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(RecoveryState::NotInRecovery),
            config: RwLock::new(RecoveryConfig::default()),
            progress: RwLock::new(RecoveryProgress::default()),
        }
    }

    /// Start recovery
    pub async fn start(&self, config: RecoveryConfig) -> Result<(), String> {
        let mut state = self.state.write().await;

        if *state != RecoveryState::NotInRecovery {
            return Err("Already in recovery".to_string());
        }

        *state = if config.standby_mode {
            RecoveryState::InStandbyMode
        } else {
            RecoveryState::InArchiveRecovery
        };

        let mut cfg = self.config.write().await;
        *cfg = config;

        let mut progress = self.progress.write().await;
        progress.state = *state;
        progress.started_at = Some(chrono::Utc::now().timestamp());

        Ok(())
    }

    /// Update progress
    pub async fn update_progress(&self, replayed_lsn: u64, received_lsn: u64) {
        let mut progress = self.progress.write().await;
        progress.replayed_lsn = replayed_lsn;
        progress.received_lsn = received_lsn;
        progress.current_lsn = replayed_lsn;

        if let Some(target) = progress.target_lsn {
            if target > 0 {
                progress.recovery_percentage = Some((replayed_lsn as f64 / target as f64) * 100.0);
            }
        }
    }

    /// Check if recovery target reached
    pub async fn is_target_reached(&self) -> bool {
        let config = self.config.read().await;
        let progress = self.progress.read().await;

        match &config.recovery_target {
            Some(RecoveryTarget::Lsn(target)) => progress.replayed_lsn >= *target,
            Some(RecoveryTarget::Time(target)) => chrono::Utc::now().timestamp() >= *target,
            Some(RecoveryTarget::Immediate) => true,
            _ => false,
        }
    }

    /// End recovery
    pub async fn end(&self) -> Result<(), String> {
        let mut state = self.state.write().await;

        if *state == RecoveryState::NotInRecovery {
            return Err("Not in recovery".to_string());
        }

        *state = RecoveryState::NotInRecovery;

        let mut progress = self.progress.write().await;
        progress.state = RecoveryState::NotInRecovery;

        Ok(())
    }

    /// Promote to primary
    pub async fn promote(&self) -> Result<(), String> {
        let state = self.state.read().await;

        if *state != RecoveryState::InStandbyMode {
            return Err("Can only promote from standby mode".to_string());
        }

        self.end().await
    }

    /// Get state
    pub async fn get_state(&self) -> RecoveryState {
        *self.state.read().await
    }

    /// Get progress
    pub async fn get_progress(&self) -> RecoveryProgress {
        self.progress.read().await.clone()
    }

    /// Is in recovery
    pub async fn is_in_recovery(&self) -> bool {
        *self.state.read().await != RecoveryState::NotInRecovery
    }
}

impl Default for RecoveryManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Summary of a point-in-time WAL replay up to `target_timestamp`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PitrReplayReport {
    pub target_timestamp: i64,
    pub records_scanned: usize,
    pub records_applied: usize,
    pub committed_xids: Vec<u64>,
    pub aborted_xids: Vec<u64>,
}

/// Replay WAL segments from `wal_dir` up to and including `target_timestamp`.
///
/// Records strictly after `target_timestamp` are scanned for accounting but not applied.
/// Any transaction seen within the cutoff without a corresponding `Commit` record
/// (or with an explicit `Abort` record) is reported in `aborted_xids`.
pub async fn replay_wal_to_timestamp(
    wal_dir: &std::path::Path,
    target_timestamp: i64,
) -> Result<PitrReplayReport, String> {
    if !wal_dir.exists() {
        return Err(format!("WAL directory does not exist: {}", wal_dir.display()));
    }

    let wal = WalManager::new(wal_dir.to_path_buf());
    let records = wal.replay().await?;

    let records_scanned = records.len();
    let mut records_applied = 0usize;
    let mut seen_xids = BTreeSet::new();
    let mut committed = BTreeSet::new();
    let mut explicitly_aborted = BTreeSet::new();

    for record in records {
        if record.timestamp > target_timestamp {
            continue;
        }
        records_applied += 1;

        match record.record_type {
            WalRecordType::Commit => {
                committed.insert(record.xid);
                explicitly_aborted.remove(&record.xid);
            }
            WalRecordType::Abort => {
                explicitly_aborted.insert(record.xid);
                committed.remove(&record.xid);
            }
            WalRecordType::Checkpoint | WalRecordType::Standby if record.xid == 0 => {}
            _ => {
                seen_xids.insert(record.xid);
            }
        }
    }

    let mut aborted = explicitly_aborted;
    for xid in seen_xids {
        if !committed.contains(&xid) {
            aborted.insert(xid);
        }
    }

    Ok(PitrReplayReport {
        target_timestamp,
        records_scanned,
        records_applied,
        committed_xids: committed.into_iter().collect(),
        aborted_xids: aborted.into_iter().collect(),
    })
}

#[cfg(test)]
mod backup_tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_create_snapshot() {
        let dir = TempDir::new().unwrap();
        let mgr = BackupManager::new(dir.path().to_str().unwrap());
        let result = mgr.create_snapshot("test_db").await;
        assert!(result.is_ok(), "snapshot failed: {:?}", result);
        let snap = result.unwrap();
        assert!(!snap.id.is_empty());
        assert!(snap.path.exists());
    }

    #[tokio::test]
    async fn test_list_snapshots() {
        let dir = TempDir::new().unwrap();
        let mgr = BackupManager::new(dir.path().to_str().unwrap());
        mgr.create_snapshot("test_db").await.unwrap();
        mgr.create_snapshot("test_db").await.unwrap();
        let snaps = mgr.list_snapshots("test_db").await.unwrap();
        assert_eq!(snaps.len(), 2);
    }

    #[tokio::test]
    async fn test_snapshot_compressed() {
        let dir = TempDir::new().unwrap();
        let mgr = BackupManager::new(dir.path().to_str().unwrap());
        let snap = mgr.create_snapshot("test_db").await.unwrap();
        let metadata = std::fs::metadata(&snap.path).unwrap();
        assert!(metadata.len() > 0);
    }

    #[tokio::test]
    async fn test_restore_from_snapshot() {
        let dir = TempDir::new().unwrap();
        let mgr = BackupManager::new(dir.path().to_str().unwrap());
        let snap = mgr.create_snapshot("test_db").await.unwrap();
        let restore_dir = TempDir::new().unwrap();
        let result = mgr
            .restore_snapshot(&snap.id, restore_dir.path().to_str().unwrap())
            .await;
        assert!(result.is_ok(), "restore failed: {:?}", result);
    }

    #[tokio::test]
    async fn test_backup_metadata_persisted() {
        let dir = TempDir::new().unwrap();
        let mgr = BackupManager::new(dir.path().to_str().unwrap());
        let snap = mgr.create_snapshot("test_db").await.unwrap();
        let mgr2 = BackupManager::new(dir.path().to_str().unwrap());
        let snaps = mgr2.list_snapshots("test_db").await.unwrap();
        assert!(snaps.iter().any(|s| s.id == snap.id));
    }

    #[tokio::test]
    async fn test_replay_wal_to_timestamp_pitr_cutoff() {
        use crate::wal::WalRecord;
        use std::io::Write;

        let wal_dir = TempDir::new().unwrap();
        let seg_path = wal_dir.path().join("000000010000000000000000");
        let mut file = std::fs::File::create(&seg_path).unwrap();

        let records = vec![
            // xid 1: committed before cutoff
            WalRecord {
                lsn: 0,
                prev_lsn: 0,
                xid: 1,
                record_type: WalRecordType::Insert,
                data: b"row1".to_vec(),
                timestamp: 100,
            },
            WalRecord {
                lsn: 1,
                prev_lsn: 0,
                xid: 1,
                record_type: WalRecordType::Commit,
                data: Vec::new(),
                timestamp: 150,
            },
            // xid 2: explicitly aborted at exact cutoff (inclusive)
            WalRecord {
                lsn: 2,
                prev_lsn: 1,
                xid: 2,
                record_type: WalRecordType::Update,
                data: b"row2".to_vec(),
                timestamp: 180,
            },
            WalRecord {
                lsn: 3,
                prev_lsn: 2,
                xid: 2,
                record_type: WalRecordType::Abort,
                data: Vec::new(),
                timestamp: 200,
            },
            // xid 3: started before cutoff, committed AFTER cutoff -> treated as aborted/uncommitted
            WalRecord {
                lsn: 4,
                prev_lsn: 3,
                xid: 3,
                record_type: WalRecordType::Insert,
                data: b"row3".to_vec(),
                timestamp: 190,
            },
            // Checkpoint with xid 0 at cutoff should not pollute XID lists
            WalRecord {
                lsn: 5,
                prev_lsn: 4,
                xid: 0,
                record_type: WalRecordType::Checkpoint,
                data: Vec::new(),
                timestamp: 200,
            },
            WalRecord {
                lsn: 6,
                prev_lsn: 5,
                xid: 3,
                record_type: WalRecordType::Commit,
                data: Vec::new(),
                timestamp: 250,
            },
            // xid 4: entirely after cutoff
            WalRecord {
                lsn: 7,
                prev_lsn: 6,
                xid: 4,
                record_type: WalRecordType::Insert,
                data: b"row4".to_vec(),
                timestamp: 300,
            },
            WalRecord {
                lsn: 8,
                prev_lsn: 7,
                xid: 4,
                record_type: WalRecordType::Commit,
                data: Vec::new(),
                timestamp: 310,
            },
        ];

        for rec in &records {
            let encoded = bincode::serialize(rec).unwrap();
            file.write_all(&encoded).unwrap();
        }
        file.sync_data().unwrap();
        drop(file);

        let report = replay_wal_to_timestamp(wal_dir.path(), 200).await.unwrap();
        assert_eq!(report.target_timestamp, 200);
        assert_eq!(report.records_scanned, 9);
        assert_eq!(report.records_applied, 6);
        assert_eq!(report.committed_xids, vec![1]);
        assert_eq!(report.aborted_xids, vec![2, 3]);
    }
}
