//! Nucleus Module - Quantum-Inspired Reactive Data System
//!
//! Implements reactive data atoms with subscriptions, computed values, and triggers.
//! Attention is Why = (cause, spin): cause explains durable/live origin; spin is urgency.

use serde::{Deserialize, Serialize};
use slotmap::{new_key_type, SlotMap};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};

new_key_type! { pub struct AtomKey; }

/// Origin of an attention-worthy change (source kind for Why.cause).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CauseSource {
    Sql,
    Tantivy,
    Lance,
    Nucleus,
    Petgraph,
    Embedding,
    External,
    Unknown,
}

/// Why this attention is true: durable/live change that produced it.
/// Product model: Why = (cause, spin). Spin remains on the Atom.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Cause {
    pub source: CauseSource,
    pub source_id: Option<String>,
    pub reason: String,
    /// Unix timestamp (seconds), same convention as Atom.last_updated.
    pub at: i64,
}

impl Cause {
    pub fn new(source: CauseSource, reason: impl Into<String>) -> Self {
        Self {
            source,
            source_id: None,
            reason: reason.into(),
            at: chrono::Utc::now().timestamp(),
        }
    }

    pub fn with_source_id(mut self, source_id: impl Into<String>) -> Self {
        self.source_id = Some(source_id.into());
        self
    }

    pub fn unknown(reason: impl Into<String>) -> Self {
        Self::new(CauseSource::Unknown, reason)
    }
}

/// Atom: Core reactive data unit (Nucleus + Electrons + Spin)
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Atom {
    pub id: String,
    pub nucleus: serde_json::Value, // Core data
    pub electrons: Vec<String>,     // Related atom IDs
    pub spin: f64,                  // Real-time state (sentiment, price, etc.)
    pub version: u64,
    pub last_updated: i64,
    pub metadata: HashMap<String, String>,
    /// Last cause explaining why this atom needs attention (Why without replaying changelog).
    pub last_cause: Option<Cause>,
}

/// Change event for reactive subscriptions
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AtomChange {
    pub atom_id: String,
    pub change_type: ChangeType,
    pub old_value: Option<serde_json::Value>,
    pub new_value: serde_json::Value,
    pub timestamp: i64,
    /// Cause of this change (Why); strongly preferred for attention-worthy updates.
    pub cause: Option<Cause>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ChangeType {
    Created,
    Updated,
    SpinChanged,
    ElectronAdded,
    ElectronRemoved,
    Deleted,
}

/// Computed atom definition
#[derive(Clone)]
pub struct ComputedAtom {
    pub id: String,
    pub dependencies: Vec<String>,
    pub compute_fn: Arc<dyn Fn(&[Atom]) -> serde_json::Value + Send + Sync>,
}

/// Trigger definition
#[derive(Clone)]
pub struct Trigger {
    pub id: String,
    pub condition: TriggerCondition,
    pub action: Arc<dyn Fn(&Atom, &AtomChange) + Send + Sync>,
}

#[derive(Clone, Debug)]
pub enum TriggerCondition {
    SpinAbove(f64),
    SpinBelow(f64),
    AnyChange,
    FieldChanged(String),
}

/// Nucleus system for reactive data
pub struct NucleusSystem {
    atoms: RwLock<SlotMap<AtomKey, Atom>>,
    id_map: RwLock<HashMap<String, AtomKey>>,
    change_tx: broadcast::Sender<AtomChange>,
    subscriptions: RwLock<HashMap<String, HashSet<String>>>, // atom_id -> subscriber_ids
    computed: RwLock<HashMap<String, ComputedAtom>>,
    triggers: RwLock<Vec<Trigger>>,
}

impl NucleusSystem {
    pub fn new() -> Self {
        let (change_tx, _) = broadcast::channel(10000);
        Self {
            atoms: RwLock::new(SlotMap::with_key()),
            id_map: RwLock::new(HashMap::new()),
            change_tx,
            subscriptions: RwLock::new(HashMap::new()),
            computed: RwLock::new(HashMap::new()),
            triggers: RwLock::new(Vec::new()),
        }
    }

    /// Create a new atom (default Nucleus cause).
    pub async fn create_atom(&self, id: &str, nucleus: serde_json::Value) -> AtomKey {
        self.create_atom_with_cause(
            id,
            nucleus,
            Some(Cause::new(CauseSource::Nucleus, "atom created")),
        )
        .await
    }

    /// Create a new atom with an explicit optional attention cause.
    pub async fn create_atom_with_cause(
        &self,
        id: &str,
        nucleus: serde_json::Value,
        cause: Option<Cause>,
    ) -> AtomKey {
        let now = chrono::Utc::now().timestamp();
        let atom = Atom {
            id: id.to_string(),
            nucleus: nucleus.clone(),
            electrons: vec![],
            spin: 0.0,
            version: 1,
            last_updated: now,
            metadata: HashMap::new(),
            last_cause: cause.clone(),
        };

        let mut atoms = self.atoms.write().await;
        let mut id_map = self.id_map.write().await;
        let key = atoms.insert(atom);
        id_map.insert(id.to_string(), key);
        drop(id_map);
        drop(atoms);

        // Emit change event
        let _ = self.change_tx.send(AtomChange {
            atom_id: id.to_string(),
            change_type: ChangeType::Created,
            old_value: None,
            new_value: nucleus,
            timestamp: now,
            cause,
        });

        key
    }

    /// Create or update an attention signal atom with payload, spin, and explicit cause.
    ///
    /// Used by causal producers (SQL compliance/triggers, log anomaly detectors,
    /// data quality monitors) to surface attention-worthy events in Nucleus and `/api/why`.
    pub async fn upsert_signal(
        &self,
        id: &str,
        nucleus: serde_json::Value,
        spin: f64,
        cause: Cause,
    ) {
        if self.get_atom(id).await.is_none() {
            self.create_atom_with_cause(id, nucleus, Some(cause.clone()))
                .await;
            self.update_spin_with_cause(id, spin, Some(cause)).await;
        } else {
            self.update_nucleus_with_cause(id, nucleus, Some(cause.clone()))
                .await;
            self.update_spin_with_cause(id, spin, Some(cause)).await;
        }
    }

    /// Update atom nucleus (no explicit cause; default Nucleus source).
    pub async fn update_nucleus(&self, id: &str, nucleus: serde_json::Value) -> bool {
        self.update_nucleus_with_cause(
            id,
            nucleus,
            Some(Cause::new(CauseSource::Nucleus, "nucleus updated")),
        )
        .await
    }

    /// Update atom nucleus with an explicit attention cause.
    ///
    /// When `cause` is `None`, the atom's existing [`Atom::last_cause`] is kept unchanged.
    /// [`AtomChange::cause`] on the emitted event is the **effective** cause: the new value
    /// if provided, otherwise the previous `last_cause`.
    pub async fn update_nucleus_with_cause(
        &self,
        id: &str,
        nucleus: serde_json::Value,
        cause: Option<Cause>,
    ) -> bool {
        let id_map = self.id_map.read().await;
        if let Some(&key) = id_map.get(id) {
            drop(id_map);
            let mut atoms = self.atoms.write().await;
            if let Some(atom) = atoms.get_mut(key) {
                let old_value = atom.nucleus.clone();
                atom.nucleus = nucleus.clone();
                atom.version += 1;
                atom.last_updated = chrono::Utc::now().timestamp();
                let effective_cause = match cause {
                    Some(ref c) => {
                        atom.last_cause = Some(c.clone());
                        Some(c.clone())
                    }
                    None => atom.last_cause.clone(),
                };

                let change = AtomChange {
                    atom_id: id.to_string(),
                    change_type: ChangeType::Updated,
                    old_value: Some(old_value),
                    new_value: nucleus,
                    timestamp: atom.last_updated,
                    cause: effective_cause,
                };

                drop(atoms);
                let _ = self.change_tx.send(change.clone());
                self.check_triggers(id, &change).await;
                self.update_computed_atoms(id).await;

                return true;
            }
        }
        false
    }

    /// Update spin value (no explicit cause; default Nucleus source).
    pub async fn update_spin(&self, id: &str, spin: f64) -> bool {
        self.update_spin_with_cause(
            id,
            spin,
            Some(Cause::new(CauseSource::Nucleus, "spin updated")),
        )
        .await
    }

    /// Update spin with an explicit attention cause (Why = cause + spin).
    ///
    /// When `cause` is `None`, the atom's existing [`Atom::last_cause`] is kept unchanged.
    /// [`AtomChange::cause`] on the emitted event is the **effective** cause: the new value
    /// if provided, otherwise the previous `last_cause`.
    pub async fn update_spin_with_cause(&self, id: &str, spin: f64, cause: Option<Cause>) -> bool {
        let id_map = self.id_map.read().await;
        if let Some(&key) = id_map.get(id) {
            drop(id_map);
            let mut atoms = self.atoms.write().await;
            if let Some(atom) = atoms.get_mut(key) {
                let old_spin = atom.spin;
                atom.spin = spin;
                atom.last_updated = chrono::Utc::now().timestamp();
                let effective_cause = match cause {
                    Some(ref c) => {
                        atom.last_cause = Some(c.clone());
                        Some(c.clone())
                    }
                    None => atom.last_cause.clone(),
                };

                let change = AtomChange {
                    atom_id: id.to_string(),
                    change_type: ChangeType::SpinChanged,
                    old_value: Some(serde_json::json!(old_spin)),
                    new_value: serde_json::json!(spin),
                    timestamp: atom.last_updated,
                    cause: effective_cause,
                };

                drop(atoms);
                let _ = self.change_tx.send(change.clone());
                self.check_triggers(id, &change).await;

                return true;
            }
        }
        false
    }

    /// Add electron (relationship)
    pub async fn add_electron(&self, nucleus_id: &str, electron_id: &str) -> bool {
        let id_map = self.id_map.read().await;
        if let Some(&key) = id_map.get(nucleus_id) {
            drop(id_map);
            let mut atoms = self.atoms.write().await;
            if let Some(atom) = atoms.get_mut(key) {
                if !atom.electrons.contains(&electron_id.to_string()) {
                    atom.electrons.push(electron_id.to_string());
                    let cause = Cause::new(CauseSource::Nucleus, "electron added");
                    atom.last_cause = Some(cause.clone());

                    let _ = self.change_tx.send(AtomChange {
                        atom_id: nucleus_id.to_string(),
                        change_type: ChangeType::ElectronAdded,
                        old_value: None,
                        new_value: serde_json::json!(electron_id),
                        timestamp: chrono::Utc::now().timestamp(),
                        cause: Some(cause),
                    });
                }
                return true;
            }
        }
        false
    }

    /// Subscribe to changes
    pub fn subscribe(&self) -> broadcast::Receiver<AtomChange> {
        self.change_tx.subscribe()
    }

    /// Register computed atom
    pub async fn register_computed<F>(&self, id: &str, dependencies: Vec<String>, compute_fn: F)
    where
        F: Fn(&[Atom]) -> serde_json::Value + Send + Sync + 'static,
    {
        let computed = ComputedAtom {
            id: id.to_string(),
            dependencies,
            compute_fn: Arc::new(compute_fn),
        };

        let mut computeds = self.computed.write().await;
        computeds.insert(id.to_string(), computed);
    }

    /// Get computed value
    pub async fn get_computed(&self, id: &str) -> Option<serde_json::Value> {
        let computeds = self.computed.read().await;
        let computed = computeds.get(id)?;

        let atoms = self.atoms.read().await;
        let id_map = self.id_map.read().await;

        let dep_atoms: Vec<Atom> = computed
            .dependencies
            .iter()
            .filter_map(|dep_id| id_map.get(dep_id).and_then(|&key| atoms.get(key).cloned()))
            .collect();

        Some((computed.compute_fn)(&dep_atoms))
    }

    /// Update computed atoms when dependencies change
    async fn update_computed_atoms(&self, changed_id: &str) {
        let computeds = self.computed.read().await;
        for (id, computed) in computeds.iter() {
            if computed.dependencies.contains(&changed_id.to_string()) {
                // Recompute and notify
                if let Some(value) = self.get_computed(id).await {
                    let cause = Cause::new(CauseSource::Nucleus, "computed atom recomputed")
                        .with_source_id(changed_id);
                    let _ = self.change_tx.send(AtomChange {
                        atom_id: id.clone(),
                        change_type: ChangeType::Updated,
                        old_value: None,
                        new_value: value,
                        timestamp: chrono::Utc::now().timestamp(),
                        cause: Some(cause),
                    });
                }
            }
        }
    }

    /// Register trigger
    pub async fn register_trigger<F>(&self, id: &str, condition: TriggerCondition, action: F)
    where
        F: Fn(&Atom, &AtomChange) + Send + Sync + 'static,
    {
        let trigger = Trigger {
            id: id.to_string(),
            condition,
            action: Arc::new(action),
        };

        let mut triggers = self.triggers.write().await;
        triggers.push(trigger);
    }

    /// Check and fire triggers
    async fn check_triggers(&self, atom_id: &str, change: &AtomChange) {
        let atom = self.get_atom(atom_id).await;
        let atom = match atom {
            Some(a) => a,
            None => return,
        };

        let triggers = self.triggers.read().await;
        for trigger in triggers.iter() {
            let should_fire = match &trigger.condition {
                TriggerCondition::SpinAbove(threshold) => atom.spin > *threshold,
                TriggerCondition::SpinBelow(threshold) => atom.spin < *threshold,
                TriggerCondition::AnyChange => true,
                TriggerCondition::FieldChanged(_) => {
                    matches!(change.change_type, ChangeType::Updated)
                }
            };

            if should_fire {
                (trigger.action)(&atom, change);
            }
        }
    }

    /// Get atom by ID
    pub async fn get_atom(&self, id: &str) -> Option<Atom> {
        let id_map = self.id_map.read().await;
        if let Some(&key) = id_map.get(id) {
            let atoms = self.atoms.read().await;
            return atoms.get(key).cloned();
        }
        None
    }

    /// Get atoms with high spin
    pub async fn get_high_spin(&self, threshold: f64) -> Vec<Atom> {
        let atoms = self.atoms.read().await;
        atoms
            .values()
            .filter(|a| a.spin.abs() >= threshold)
            .cloned()
            .collect()
    }

    /// Get topology as graph
    pub async fn get_topology(&self) -> serde_json::Value {
        let atoms = self.atoms.read().await;
        let nodes: Vec<_> = atoms
            .values()
            .map(|a| {
                serde_json::json!({
                    "id": a.id, "spin": a.spin, "version": a.version
                })
            })
            .collect();
        let edges: Vec<_> = atoms
            .values()
            .flat_map(|a| {
                a.electrons
                    .iter()
                    .map(|e| serde_json::json!({"from": a.id, "to": e}))
                    .collect::<Vec<_>>()
            })
            .collect();
        serde_json::json!({"nodes": nodes, "edges": edges})
    }

    /// Delete atom
    pub async fn delete_atom(&self, id: &str) -> bool {
        let mut id_map = self.id_map.write().await;
        if let Some(key) = id_map.remove(id) {
            let mut atoms = self.atoms.write().await;
            if atoms.remove(key).is_some() {
                let cause = Cause::new(CauseSource::Nucleus, "atom deleted");
                let _ = self.change_tx.send(AtomChange {
                    atom_id: id.to_string(),
                    change_type: ChangeType::Deleted,
                    old_value: None,
                    new_value: serde_json::Value::Null,
                    timestamp: chrono::Utc::now().timestamp(),
                    cause: Some(cause),
                });
                return true;
            }
        }
        false
    }

    /// Count atoms
    pub async fn count(&self) -> usize {
        let atoms = self.atoms.read().await;
        atoms.len()
    }

    /// List all atoms
    pub async fn list_atoms(&self) -> Vec<Atom> {
        let atoms = self.atoms.read().await;
        atoms.values().cloned().collect()
    }

    /// Add a trigger
    pub async fn add_trigger<F>(&self, id: &str, condition: TriggerCondition, action: F)
    where
        F: Fn(&Atom, &AtomChange) + Send + Sync + 'static,
    {
        let trigger = Trigger {
            id: id.to_string(),
            condition,
            action: Arc::new(action),
        };
        self.triggers.write().await.push(trigger);
    }

    /// Remove a trigger
    pub async fn remove_trigger(&self, id: &str) {
        let mut triggers = self.triggers.write().await;
        triggers.retain(|t| t.id != id);
    }

    /// List triggers
    pub async fn list_triggers(&self) -> Vec<(String, TriggerCondition)> {
        let triggers = self.triggers.read().await;
        triggers
            .iter()
            .map(|t| (t.id.clone(), t.condition.clone()))
            .collect()
    }

    /// Remove electron
    pub async fn remove_electron(&self, nucleus_id: &str, electron_id: &str) -> bool {
        let id_map = self.id_map.read().await;
        if let Some(&key) = id_map.get(nucleus_id) {
            drop(id_map);
            let mut atoms = self.atoms.write().await;
            if let Some(atom) = atoms.get_mut(key) {
                atom.electrons.retain(|e| e != electron_id);
                let cause = Cause::new(CauseSource::Nucleus, "electron removed");
                atom.last_cause = Some(cause.clone());
                let _ = self.change_tx.send(AtomChange {
                    atom_id: nucleus_id.to_string(),
                    change_type: ChangeType::ElectronRemoved,
                    old_value: Some(serde_json::json!(electron_id)),
                    new_value: serde_json::Value::Null,
                    timestamp: chrono::Utc::now().timestamp(),
                    cause: Some(cause),
                });
                return true;
            }
        }
        false
    }

    /// List computed atoms
    pub async fn list_computed(&self) -> Vec<String> {
        let computed = self.computed.read().await;
        computed.keys().cloned().collect()
    }
}

impl Default for NucleusSystem {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_nucleus_system() {
        let system = NucleusSystem::new();

        system
            .create_atom("atom1", serde_json::json!({"value": 100}))
            .await;
        system.update_spin("atom1", 0.75).await;

        let atom = system.get_atom("atom1").await.unwrap();
        assert_eq!(atom.spin, 0.75);
    }

    #[tokio::test]
    async fn test_subscriptions() {
        let system = NucleusSystem::new();
        let mut rx = system.subscribe();

        system.create_atom("atom1", serde_json::json!({})).await;

        let change = rx.recv().await.unwrap();
        assert!(matches!(change.change_type, ChangeType::Created));
        assert!(change.cause.is_some());
    }

    #[tokio::test]
    async fn test_update_spin_with_cause_stores_last_cause() {
        let system = NucleusSystem::new();
        system.create_atom("a1", serde_json::json!({"x": 1})).await;

        let cause =
            Cause::new(CauseSource::Sql, "row updated in orders").with_source_id("orders:42");
        let ok = system
            .update_spin_with_cause("a1", 0.9, Some(cause.clone()))
            .await;
        assert!(ok);

        let atom = system.get_atom("a1").await.unwrap();
        let last = atom.last_cause.expect("last_cause should be set");
        assert_eq!(last.source, CauseSource::Sql);
        assert_eq!(last.source_id.as_deref(), Some("orders:42"));
        assert_eq!(last.reason, "row updated in orders");
        assert_eq!(atom.spin, 0.9);
    }

    #[tokio::test]
    async fn test_atom_change_includes_cause() {
        let system = NucleusSystem::new();
        let mut rx = system.subscribe();

        system.create_atom("a2", serde_json::json!({})).await;
        let _ = rx.recv().await.unwrap(); // Created

        let cause =
            Cause::new(CauseSource::Tantivy, "search hit boosted").with_source_id("doc:abc");
        system
            .update_spin_with_cause("a2", 0.5, Some(cause.clone()))
            .await;

        let change = rx.recv().await.unwrap();
        assert!(matches!(change.change_type, ChangeType::SpinChanged));
        let c = change.cause.expect("AtomChange should carry cause");
        assert_eq!(c.source, CauseSource::Tantivy);
        assert_eq!(c.source_id.as_deref(), Some("doc:abc"));
        assert_eq!(c.reason, "search hit boosted");
    }

    #[tokio::test]
    async fn test_get_high_spin_exposes_last_cause() {
        let system = NucleusSystem::new();
        system.create_atom("hot", serde_json::json!({})).await;
        system.create_atom("cold", serde_json::json!({})).await;

        let cause = Cause::new(CauseSource::Embedding, "similarity spike").with_source_id("vec:7");
        system.update_spin_with_cause("hot", 0.8, Some(cause)).await;
        system.update_spin("cold", 0.1).await;

        let high = system.get_high_spin(0.5).await;
        assert_eq!(high.len(), 1);
        assert_eq!(high[0].id, "hot");
        let last = high[0]
            .last_cause
            .as_ref()
            .expect("high_spin atom exposes last_cause");
        assert_eq!(last.source, CauseSource::Embedding);
        assert_eq!(last.source_id.as_deref(), Some("vec:7"));
        assert_eq!(last.reason, "similarity spike");
    }

    #[tokio::test]
    async fn test_update_nucleus_with_cause() {
        let system = NucleusSystem::new();
        let mut rx = system.subscribe();
        system.create_atom("n1", serde_json::json!({"v": 1})).await;
        let _ = rx.recv().await.unwrap();

        let cause =
            Cause::new(CauseSource::Lance, "vector store write").with_source_id("lance:batch-3");
        system
            .update_nucleus_with_cause("n1", serde_json::json!({"v": 2}), Some(cause))
            .await;

        let change = rx.recv().await.unwrap();
        assert!(matches!(change.change_type, ChangeType::Updated));
        assert_eq!(
            change.cause.as_ref().map(|c| c.source.clone()),
            Some(CauseSource::Lance)
        );

        let atom = system.get_atom("n1").await.unwrap();
        assert_eq!(
            atom.last_cause.as_ref().map(|c| c.reason.as_str()),
            Some("vector store write")
        );
    }

    #[tokio::test]
    async fn test_none_cause_keeps_last_cause_and_change_carries_effective() {
        let system = NucleusSystem::new();
        let mut rx = system.subscribe();

        system.create_atom("keep", serde_json::json!({"k": 1})).await;
        let _ = rx.recv().await.unwrap(); // Created

        let initial =
            Cause::new(CauseSource::External, "original why").with_source_id("ext:1");
        system
            .update_spin_with_cause("keep", 0.3, Some(initial.clone()))
            .await;
        let _ = rx.recv().await.unwrap(); // SpinChanged with explicit cause

        system.update_spin_with_cause("keep", 0.7, None).await;
        let change = rx.recv().await.unwrap();
        assert!(matches!(change.change_type, ChangeType::SpinChanged));
        let effective = change.cause.expect("change should carry effective cause");
        assert_eq!(effective.source, CauseSource::External);
        assert_eq!(effective.source_id.as_deref(), Some("ext:1"));
        assert_eq!(effective.reason, "original why");

        let atom = system.get_atom("keep").await.unwrap();
        assert_eq!(atom.spin, 0.7);
        let last = atom.last_cause.expect("last_cause unchanged when cause is None");
        assert_eq!(last.source, CauseSource::External);
        assert_eq!(last.reason, "original why");

        system
            .update_nucleus_with_cause("keep", serde_json::json!({"k": 2}), None)
            .await;
        let nucleus_change = rx.recv().await.unwrap();
        assert!(matches!(nucleus_change.change_type, ChangeType::Updated));
        let nucleus_effective = nucleus_change
            .cause
            .expect("nucleus change should carry effective cause");
        assert_eq!(nucleus_effective.reason, "original why");
        let atom = system.get_atom("keep").await.unwrap();
        assert_eq!(
            atom.last_cause.as_ref().map(|c| c.reason.as_str()),
            Some("original why")
        );
    }
}
