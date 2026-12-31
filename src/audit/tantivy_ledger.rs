//! Append-only Tantivy-backed audit ledger with BLAKE3 hash chaining
//! and optional Dilithium-3 detached signatures.

use super::{compute_entry_hash, AuditEntry};
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};
use tantivy::collector::TopDocs;
use tantivy::directory::MmapDirectory;
use tantivy::query::{AllQuery, Query, QueryParser};
use tantivy::schema::{
    Document as _, Field, Schema, TantivyDocument, Value, FAST, INDEXED, STORED, STRING, TEXT,
};
use tantivy::{doc, Index, IndexReader, IndexWriter, Order, ReloadPolicy};

const WRITER_MEMORY_BUDGET_BYTES: usize = 15_000_000;

struct LedgerChainState {
    next_seq: u64,
    last_hash: String,
}

/// Persistent, strictly append-only audit ledger indexed by Tantivy.
///
/// Entries are chained via BLAKE3 (`prev_hash` -> `hash`) using
/// [`compute_entry_hash`]. When compiled with the `pqc` feature, a Dilithium-3
/// keypair is persisted under `<path>/pqc_keys` so reopened ledgers can verify
/// previously signed entries.
pub struct TantivyAuditLedger {
    index: Index,
    writer: Mutex<IndexWriter>,
    reader: IndexReader,
    seq_field: Field,
    id_field: Field,
    timestamp_field: Field,
    actor_field: Field,
    action_field: Field,
    resource_field: Field,
    result_field: Field,
    prev_hash_field: Field,
    hash_field: Field,
    signature_field: Field,
    state: Mutex<LedgerChainState>,
    #[cfg(feature = "pqc")]
    public_key: pqcrypto_dilithium::dilithium3::PublicKey,
    #[cfg(feature = "pqc")]
    secret_key: pqcrypto_dilithium::dilithium3::SecretKey,
}

impl TantivyAuditLedger {
    /// Open an existing append-only audit ledger at `path`, or create a new one.
    pub fn open(path: &Path) -> Result<Self, String> {
        std::fs::create_dir_all(path)
            .map_err(|e| format!("Failed to create audit ledger directory: {}", e))?;

        let mut schema_builder = Schema::builder();
        schema_builder.add_u64_field("seq", INDEXED | STORED | FAST);
        schema_builder.add_text_field("id", STRING | STORED);
        schema_builder.add_u64_field("timestamp", STORED | FAST);
        schema_builder.add_text_field("actor", TEXT | STORED);
        schema_builder.add_text_field("action", STRING | STORED);
        schema_builder.add_text_field("resource", TEXT | STORED);
        schema_builder.add_text_field("result", STRING | STORED);
        schema_builder.add_text_field("prev_hash", STRING | STORED);
        schema_builder.add_text_field("hash", STRING | STORED);
        schema_builder.add_text_field("signature", STRING | STORED);
        let schema = schema_builder.build();

        let dir = MmapDirectory::open(path)
            .map_err(|e| format!("Failed to open audit ledger directory: {}", e))?;
        let index = Index::open_or_create(dir, schema)
            .map_err(|e| format!("Failed to open or create audit ledger index: {}", e))?;

        let index_schema = index.schema();
        let seq_field = get_field(&index_schema, "seq")?;
        let id_field = get_field(&index_schema, "id")?;
        let timestamp_field = get_field(&index_schema, "timestamp")?;
        let actor_field = get_field(&index_schema, "actor")?;
        let action_field = get_field(&index_schema, "action")?;
        let resource_field = get_field(&index_schema, "resource")?;
        let result_field = get_field(&index_schema, "result")?;
        let prev_hash_field = get_field(&index_schema, "prev_hash")?;
        let hash_field = get_field(&index_schema, "hash")?;
        let signature_field = get_field(&index_schema, "signature")?;

        let writer = index
            .writer(WRITER_MEMORY_BUDGET_BYTES)
            .map_err(|e| format!("Failed to create audit ledger writer: {}", e))?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .map_err(|e| format!("Failed to create audit ledger reader: {}", e))?;
        reader
            .reload()
            .map_err(|e| format!("Failed to reload audit ledger reader: {}", e))?;

        let searcher = reader.searcher();
        let latest = searcher
            .search(
                &AllQuery,
                &TopDocs::with_limit(1).order_by_u64_field("seq", Order::Desc),
            )
            .map_err(|e| format!("Failed to inspect latest audit entry: {}", e))?;

        let (next_seq, last_hash) = if let Some((last_seq, doc_addr)) = latest.into_iter().next() {
            let doc: TantivyDocument = searcher
                .doc(doc_addr)
                .map_err(|e| format!("Failed to load latest audit entry: {}", e))?;
            let hash = doc
                .get_first(hash_field)
                .and_then(|v| v.as_str())
                .unwrap_or("0")
                .to_string();
            (last_seq + 1, hash)
        } else {
            (0, "0".to_string())
        };

        #[cfg(feature = "pqc")]
        let (public_key, secret_key) = load_or_create_pqc_keypair(path)?;

        Ok(Self {
            index,
            writer: Mutex::new(writer),
            reader,
            seq_field,
            id_field,
            timestamp_field,
            actor_field,
            action_field,
            resource_field,
            result_field,
            prev_hash_field,
            hash_field,
            signature_field,
            state: Mutex::new(LedgerChainState {
                next_seq,
                last_hash,
            }),
            #[cfg(feature = "pqc")]
            public_key,
            #[cfg(feature = "pqc")]
            secret_key,
        })
    }

    /// Append a new tamper-evident audit entry and commit it to disk.
    ///
    /// This ledger is strictly append-only and never deletes or updates existing entries.
    pub fn append(
        &self,
        actor: &str,
        action: &str,
        resource: &str,
        result: &str,
    ) -> Result<AuditEntry, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "Audit ledger state lock poisoned".to_string())?;
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| "Audit ledger writer lock poisoned".to_string())?;

        let seq = state.next_seq;
        let prev_hash = state.last_hash.clone();
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| format!("System clock error: {}", e))?
            .as_secs();
        let id = uuid::Uuid::new_v4().to_string();
        let hash = compute_entry_hash(timestamp, actor, action, resource, result, &prev_hash);

        #[cfg(feature = "pqc")]
        let signature = {
            use pqcrypto_traits::sign::DetachedSignature as _;
            let sig =
                pqcrypto_dilithium::dilithium3::detached_sign(hash.as_bytes(), &self.secret_key);
            Some(hex::encode(sig.as_bytes()))
        };

        #[cfg(not(feature = "pqc"))]
        let signature: Option<String> = None;

        let document = doc!(
            self.seq_field => seq,
            self.id_field => id.as_str(),
            self.timestamp_field => timestamp,
            self.actor_field => actor,
            self.action_field => action,
            self.resource_field => resource,
            self.result_field => result,
            self.prev_hash_field => prev_hash.as_str(),
            self.hash_field => hash.as_str(),
            self.signature_field => signature.as_deref().unwrap_or(""),
        );

        writer
            .add_document(document)
            .map_err(|e| format!("Failed to append audit document: {}", e))?;
        writer
            .commit()
            .map_err(|e| format!("Failed to commit audit document: {}", e))?;
        self.reader
            .reload()
            .map_err(|e| format!("Failed to reload audit ledger reader: {}", e))?;

        state.next_seq = seq + 1;
        state.last_hash = hash.clone();

        Ok(AuditEntry {
            id,
            timestamp,
            actor: actor.to_string(),
            action: action.to_string(),
            resource: resource.to_string(),
            result: result.to_string(),
            signature,
            prev_hash,
            hash,
        })
    }

    /// Search audit entries over `actor`, `action`, `resource`, and `result`.
    /// Results are returned sorted by ascending sequence number.
    pub fn search(&self, query_str: &str, limit: usize) -> Result<Vec<AuditEntry>, String> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let searcher = self.reader.searcher();
        let trimmed = query_str.trim();
        let query: Box<dyn Query> = if trimmed.is_empty() || trimmed == "*" {
            Box::new(AllQuery)
        } else {
            let parser = QueryParser::for_index(
                &self.index,
                vec![
                    self.actor_field,
                    self.action_field,
                    self.resource_field,
                    self.result_field,
                ],
            );
            parser
                .parse_query(trimmed)
                .map_err(|e| format!("Failed to parse audit query: {}", e))?
        };

        let top_docs = searcher
            .search(&query, &TopDocs::with_limit(limit))
            .map_err(|e| format!("Audit search failed: {}", e))?;

        let mut rows = Vec::with_capacity(top_docs.len());
        for (_score, doc_addr) in top_docs {
            let doc: TantivyDocument = searcher
                .doc(doc_addr)
                .map_err(|e| format!("Failed to read audit document: {}", e))?;
            rows.push(self.doc_to_entry(&doc));
        }
        rows.sort_by_key(|(seq, _)| *seq);

        Ok(rows.into_iter().map(|(_, entry)| entry).collect())
    }

    /// Return the total number of committed entries in the ledger.
    pub fn count(&self) -> usize {
        self.reader.searcher().num_docs() as usize
    }

    /// Verify sequence continuity, `prev_hash` links, recomputed BLAKE3 hashes,
    /// and (when `pqc` is enabled) Dilithium-3 detached signatures for every entry.
    pub fn verify_chain(&self) -> Result<bool, String> {
        let total = self.count();
        if total == 0 {
            return Ok(true);
        }

        let searcher = self.reader.searcher();
        let ordered = searcher
            .search(
                &AllQuery,
                &TopDocs::with_limit(total).order_by_u64_field("seq", Order::Asc),
            )
            .map_err(|e| format!("Failed to scan audit chain: {}", e))?;

        if ordered.len() != total {
            return Ok(false);
        }

        let mut expected_seq: u64 = 0;
        let mut expected_prev = "0".to_string();

        for (_score_seq, doc_addr) in ordered {
            let doc: TantivyDocument = searcher
                .doc(doc_addr)
                .map_err(|e| format!("Failed to read audit entry: {}", e))?;
            let (seq, entry) = self.doc_to_entry(&doc);

            if seq != expected_seq || entry.prev_hash != expected_prev {
                return Ok(false);
            }

            let recomputed = compute_entry_hash(
                entry.timestamp,
                &entry.actor,
                &entry.action,
                &entry.resource,
                &entry.result,
                &entry.prev_hash,
            );
            if entry.hash != recomputed {
                return Ok(false);
            }

            #[cfg(feature = "pqc")]
            {
                use pqcrypto_traits::sign::DetachedSignature as _;
                let Some(sig_hex) = &entry.signature else {
                    return Ok(false);
                };
                let Ok(sig_bytes) = hex::decode(sig_hex) else {
                    return Ok(false);
                };
                let Ok(sig) =
                    pqcrypto_dilithium::dilithium3::DetachedSignature::from_bytes(&sig_bytes)
                else {
                    return Ok(false);
                };
                if pqcrypto_dilithium::dilithium3::verify_detached_signature(
                    &sig,
                    entry.hash.as_bytes(),
                    &self.public_key,
                )
                .is_err()
                {
                    return Ok(false);
                }
            }

            expected_prev = entry.hash;
            expected_seq += 1;
        }

        Ok(true)
    }

    fn doc_to_entry(&self, doc: &TantivyDocument) -> (u64, AuditEntry) {
        let seq = doc
            .get_first(self.seq_field)
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let id = doc
            .get_first(self.id_field)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let timestamp = doc
            .get_first(self.timestamp_field)
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let actor = doc
            .get_first(self.actor_field)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let action = doc
            .get_first(self.action_field)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let resource = doc
            .get_first(self.resource_field)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let result = doc
            .get_first(self.result_field)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let prev_hash = doc
            .get_first(self.prev_hash_field)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let hash = doc
            .get_first(self.hash_field)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let signature = doc
            .get_first(self.signature_field)
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        (
            seq,
            AuditEntry {
                id,
                timestamp,
                actor,
                action,
                resource,
                result,
                signature,
                prev_hash,
                hash,
            },
        )
    }
}

fn get_field(schema: &Schema, name: &str) -> Result<Field, String> {
    schema
        .get_field(name)
        .map_err(|e| format!("Audit ledger schema missing field '{}': {}", name, e))
}

#[cfg(feature = "pqc")]
fn load_or_create_pqc_keypair(
    base_path: &Path,
) -> Result<
    (
        pqcrypto_dilithium::dilithium3::PublicKey,
        pqcrypto_dilithium::dilithium3::SecretKey,
    ),
    String,
> {
    use pqcrypto_traits::sign::{PublicKey as _, SecretKey as _};

    let keys_dir = base_path.join("pqc_keys");
    let pk_path = keys_dir.join("dilithium3.pk");
    let sk_path = keys_dir.join("dilithium3.sk");

    match (pk_path.exists(), sk_path.exists()) {
        (true, true) => {
            let pk_bytes = std::fs::read(&pk_path)
                .map_err(|e| format!("Failed to read audit public key: {}", e))?;
            let sk_bytes = std::fs::read(&sk_path)
                .map_err(|e| format!("Failed to read audit secret key: {}", e))?;
            let pk = pqcrypto_dilithium::dilithium3::PublicKey::from_bytes(&pk_bytes)
                .map_err(|_| "Invalid audit Dilithium-3 public key".to_string())?;
            let sk = pqcrypto_dilithium::dilithium3::SecretKey::from_bytes(&sk_bytes)
                .map_err(|_| "Invalid audit Dilithium-3 secret key".to_string())?;
            Ok((pk, sk))
        }
        (false, false) => {
            std::fs::create_dir_all(&keys_dir)
                .map_err(|e| format!("Failed to create audit key directory: {}", e))?;
            let (pk, sk) = pqcrypto_dilithium::dilithium3::keypair();
            std::fs::write(&pk_path, pk.as_bytes())
                .map_err(|e| format!("Failed to persist audit public key: {}", e))?;
            std::fs::write(&sk_path, sk.as_bytes())
                .map_err(|e| format!("Failed to persist audit secret key: {}", e))?;
            Ok((pk, sk))
        }
        _ => Err("Incomplete PQC keypair in audit ledger directory".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tantivy_audit_ledger_append_search_verify_and_reopen() {
        let temp_dir = tempfile::tempdir().unwrap();

        {
            let ledger = TantivyAuditLedger::open(temp_dir.path()).unwrap();
            assert_eq!(ledger.count(), 0);
            assert!(ledger.verify_chain().unwrap());

            let e0 = ledger.append("alice", "INSERT", "users table", "ok").unwrap();
            let e1 = ledger
                .append("bob", "UPDATE", "orders ledger", "ok")
                .unwrap();
            let e2 = ledger
                .append("alice", "DELETE", "sessions cache", "denied")
                .unwrap();

            assert_eq!(e0.prev_hash, "0");
            assert_eq!(e1.prev_hash, e0.hash);
            assert_eq!(e2.prev_hash, e1.hash);
            assert_eq!(ledger.count(), 3);
            assert!(ledger.verify_chain().unwrap());

            #[cfg(feature = "pqc")]
            assert!(e0.signature.is_some() && e1.signature.is_some() && e2.signature.is_some());
            #[cfg(not(feature = "pqc"))]
            assert!(e0.signature.is_none() && e1.signature.is_none() && e2.signature.is_none());

            let by_actor = ledger.search("alice", 10).unwrap();
            assert_eq!(by_actor.len(), 2);
            assert_eq!(by_actor[0].id, e0.id);
            assert_eq!(by_actor[1].id, e2.id);

            let by_resource = ledger.search("orders", 10).unwrap();
            assert_eq!(by_resource.len(), 1);
            assert_eq!(by_resource[0].actor, "bob");
            assert_eq!(by_resource[0].id, e1.id);

            let all = ledger.search("*", 10).unwrap();
            assert_eq!(all.len(), 3);
            assert!(ledger.search("alice", 0).unwrap().is_empty());
        }

        // Reopen from disk and confirm persistence and chain verification
        let reopened = TantivyAuditLedger::open(temp_dir.path()).unwrap();
        assert_eq!(reopened.count(), 3);
        assert!(reopened.verify_chain().unwrap());

        let persisted = reopened.search("*", 10).unwrap();
        let e3 = reopened
            .append("charlie", "SELECT", "audit logs", "ok")
            .unwrap();
        assert_eq!(e3.prev_hash, persisted[2].hash);
        assert_eq!(reopened.count(), 4);
        assert!(reopened.verify_chain().unwrap());
    }
}
