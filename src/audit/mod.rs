//! Audit Module - Audit logging and Merkle tree integrity
//!
//! Provides:
//! - Basic audit logging with chain linking
//! - Merkle tree audit trail with Dilithium signatures
//! - Tamper-evident proof generation

pub mod merkle;
pub mod tantivy_ledger;

pub use merkle::{
    AuditAction, AuditActor, MerkleAuditEntry, MerkleAuditError, MerkleAuditTree, MerkleProof,
    SignedRoot,
};
pub use tantivy_ledger::TantivyAuditLedger;

use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuditEntry {
    pub id: String,
    pub timestamp: u64,
    pub actor: String,
    pub action: String,
    pub resource: String,
    pub result: String,
    pub signature: Option<String>, // Hex Dilithium-3 detached signature (when `pqc` enabled)
    pub prev_hash: String,         // Blockchain-like linking
    #[serde(default)]
    pub hash: String, // BLAKE3 hash of canonical payload
}

pub(crate) fn compute_entry_hash(
    timestamp: u64,
    actor: &str,
    action: &str,
    resource: &str,
    result: &str,
    prev_hash: &str,
) -> String {
    let canonical_payload = format!(
        "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
        timestamp,
        actor.len(),
        actor,
        action.len(),
        action,
        resource.len(),
        resource,
        result.len(),
        result,
        prev_hash.len(),
        prev_hash
    );
    blake3::hash(canonical_payload.as_bytes())
        .to_hex()
        .to_string()
}

pub struct AuditLogger {
    log: std::sync::RwLock<Vec<AuditEntry>>,
    last_hash: std::sync::RwLock<String>,
    #[cfg(feature = "pqc")]
    public_key: pqcrypto_dilithium::dilithium3::PublicKey,
    #[cfg(feature = "pqc")]
    secret_key: pqcrypto_dilithium::dilithium3::SecretKey,
}

impl AuditLogger {
    pub fn new() -> Self {
        #[cfg(feature = "pqc")]
        let (public_key, secret_key) = pqcrypto_dilithium::dilithium3::keypair();

        Self {
            log: std::sync::RwLock::new(Vec::new()),
            last_hash: std::sync::RwLock::new("0".to_string()),
            #[cfg(feature = "pqc")]
            public_key,
            #[cfg(feature = "pqc")]
            secret_key,
        }
    }

    pub fn log_event(&self, actor: &str, action: &str, resource: &str, result: &str) {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let mut log = self.log.write().unwrap();
        let mut last_hash = self.last_hash.write().unwrap();
        let prev_hash = last_hash.clone();

        let entry_hash = compute_entry_hash(ts, actor, action, resource, result, &prev_hash);

        #[cfg(feature = "pqc")]
        let signature = {
            use pqcrypto_traits::sign::DetachedSignature as _;
            let sig = pqcrypto_dilithium::dilithium3::detached_sign(
                entry_hash.as_bytes(),
                &self.secret_key,
            );
            Some(hex::encode(sig.as_bytes()))
        };

        #[cfg(not(feature = "pqc"))]
        let signature = None;

        let entry = AuditEntry {
            id: uuid::Uuid::new_v4().to_string(),
            timestamp: ts,
            actor: actor.to_string(),
            action: action.to_string(),
            resource: resource.to_string(),
            result: result.to_string(),
            signature,
            prev_hash,
            hash: entry_hash.clone(),
        };

        log.push(entry);
        *last_hash = entry_hash;
    }

    pub fn verify_integrity(&self) -> bool {
        let log = self.log.read().unwrap();
        let mut expected_prev = "0".to_string();

        for entry in log.iter() {
            if entry.prev_hash != expected_prev {
                return false;
            }

            let computed = compute_entry_hash(
                entry.timestamp,
                &entry.actor,
                &entry.action,
                &entry.resource,
                &entry.result,
                &entry.prev_hash,
            );

            if entry.hash != computed {
                return false;
            }

            #[cfg(feature = "pqc")]
            {
                use pqcrypto_traits::sign::DetachedSignature as _;
                let Some(sig_hex) = &entry.signature else {
                    return false;
                };
                let Ok(sig_bytes) = hex::decode(sig_hex) else {
                    return false;
                };
                let Ok(sig) =
                    pqcrypto_dilithium::dilithium3::DetachedSignature::from_bytes(&sig_bytes)
                else {
                    return false;
                };
                if pqcrypto_dilithium::dilithium3::verify_detached_signature(
                    &sig,
                    entry.hash.as_bytes(),
                    &self.public_key,
                )
                .is_err()
                {
                    return false;
                }
            }

            expected_prev = entry.hash.clone();
        }

        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_audit_logger_chain_verifies_and_detects_tampering() {
        let logger = AuditLogger::new();
        logger.log_event("alice", "INSERT", "users", "ok");
        logger.log_event("bob", "UPDATE", "orders", "ok");
        logger.log_event("charlie", "DELETE", "sessions", "ok");

        assert!(logger.verify_integrity());

        {
            let log = logger.log.read().unwrap();
            assert_eq!(log.len(), 3);
            assert_eq!(log[0].prev_hash, "0");
            assert_eq!(log[1].prev_hash, log[0].hash);
            assert_eq!(log[2].prev_hash, log[1].hash);
            for entry in log.iter() {
                assert_eq!(entry.hash.len(), 64);
                assert_ne!(entry.signature.as_deref(), Some("simulated_signature"));
                #[cfg(feature = "pqc")]
                assert!(entry.signature.is_some());
                #[cfg(not(feature = "pqc"))]
                assert!(entry.signature.is_none());
            }
        }

        let original_action = {
            let mut log = logger.log.write().unwrap();
            let orig = log[1].action.clone();
            log[1].action = "DROP_TABLE".to_string();
            orig
        };
        assert!(!logger.verify_integrity());

        {
            let mut log = logger.log.write().unwrap();
            log[1].action = original_action;
        }
        assert!(logger.verify_integrity());

        {
            let mut log = logger.log.write().unwrap();
            log[2].prev_hash = "tampered_prev_hash".to_string();
        }
        assert!(!logger.verify_integrity());
    }
}
