//! Content-addressed Merkle DAG for branching immutable history.
//!
//! Nodes are identified by a deterministic SHA-256 content ID (`cid`) computed
//! over sorted parent CIDs, canonicalized JSON payload, and commit message.
//! Timestamps are stored as metadata and excluded from the CID so identical
//! content always produces the same identifier.

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

/// A single immutable node in a [`MerkleDag`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DagNode {
    /// Content-addressed SHA-256 hex digest identifying this node.
    pub cid: String,
    /// CIDs of parent nodes (empty for root commits).
    pub parents: Vec<String>,
    /// Arbitrary JSON payload stored at this node.
    pub payload: Value,
    /// Human-readable commit message.
    pub message: String,
    /// Unix timestamp (seconds) recorded when the node was committed.
    pub timestamp: i64,
}

/// Write a `serde_json::Value` in canonical form with object keys sorted
/// lexicographically at every nesting level.
fn write_canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            let encoded = serde_json::to_string(n).expect("JSON number serialization cannot fail");
            out.push_str(&encoded);
        }
        Value::String(s) => {
            let encoded = serde_json::to_string(s).expect("JSON string serialization cannot fail");
            out.push_str(&encoded);
        }
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut entries: Vec<(&str, &Value)> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            entries.sort_unstable_by_key(|(k, _)| *k);

            out.push('{');
            for (i, (key, val)) in entries.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                let encoded_key =
                    serde_json::to_string(key).expect("JSON string serialization cannot fail");
                out.push_str(&encoded_key);
                out.push(':');
                write_canonical_json(val, out);
            }
            out.push('}');
        }
    }
}

/// Compute the deterministic canonical SHA-256 content ID (hex-encoded) for a node.
///
/// Parent CIDs are sorted lexicographically and JSON object keys in `payload`
/// are canonicalized recursively before hashing, so input ordering does not
/// affect the resulting CID.
pub fn compute_cid(parents: &[String], payload: &Value, message: &str) -> String {
    let mut sorted_parents: Vec<&str> = parents.iter().map(String::as_str).collect();
    sorted_parents.sort_unstable();

    let mut canonical = String::new();
    canonical.push_str(r#"{"message":"#);
    let encoded_msg =
        serde_json::to_string(message).expect("JSON string serialization cannot fail");
    canonical.push_str(&encoded_msg);

    canonical.push_str(r#","parents":["#);
    for (i, parent) in sorted_parents.iter().enumerate() {
        if i > 0 {
            canonical.push(',');
        }
        let encoded_parent =
            serde_json::to_string(parent).expect("JSON string serialization cannot fail");
        canonical.push_str(&encoded_parent);
    }
    canonical.push(']');

    canonical.push_str(r#","payload":"#);
    write_canonical_json(payload, &mut canonical);
    canonical.push('}');

    hex::encode(Sha256::digest(canonical.as_bytes()))
}

/// An in-memory content-addressed Merkle DAG supporting branching, merges,
/// ancestry traversal, lowest common ancestor queries, and full integrity
/// verification.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MerkleDag {
    nodes: BTreeMap<String, DagNode>,
}

impl MerkleDag {
    /// Create an empty `MerkleDag`.
    pub fn new() -> Self {
        Self {
            nodes: BTreeMap::new(),
        }
    }

    /// Commit a new node referencing the given parent CIDs.
    ///
    /// Fails if any parent CID does not already exist in the DAG. Re-committing
    /// identical `(parents, payload, message)` content is idempotent and returns
    /// the existing CID without altering the stored node's timestamp.
    pub fn commit(
        &mut self,
        parents: Vec<String>,
        payload: Value,
        message: impl Into<String>,
    ) -> Result<String, String> {
        for parent in &parents {
            if !self.nodes.contains_key(parent) {
                return Err(format!("Parent CID not found: {parent}"));
            }
        }

        let message = message.into();
        let cid = compute_cid(&parents, &payload, &message);

        if !self.nodes.contains_key(&cid) {
            let node = DagNode {
                cid: cid.clone(),
                parents,
                payload,
                message,
                timestamp: Utc::now().timestamp(),
            };
            self.nodes.insert(cid.clone(), node);
        }

        Ok(cid)
    }

    /// Look up a node by its CID.
    pub fn get(&self, cid: &str) -> Option<&DagNode> {
        self.nodes.get(cid)
    }

    /// Return all ancestor CIDs reachable from `cid` via BFS over parent links,
    /// deduplicated and excluding `cid` itself.
    pub fn ancestors(&self, cid: &str) -> Result<Vec<String>, String> {
        let start = self
            .nodes
            .get(cid)
            .ok_or_else(|| format!("Node CID not found: {cid}"))?;

        let mut visited: HashSet<String> = HashSet::new();
        let mut queue: VecDeque<String> = VecDeque::new();
        let mut result: Vec<String> = Vec::new();

        // Guard against including `cid` even if a tampered DAG contains a cycle.
        visited.insert(cid.to_string());

        for parent in &start.parents {
            if visited.insert(parent.clone()) {
                queue.push_back(parent.clone());
            }
        }

        while let Some(current_cid) = queue.pop_front() {
            result.push(current_cid.clone());
            if let Some(node) = self.nodes.get(&current_cid) {
                for parent in &node.parents {
                    if visited.insert(parent.clone()) {
                        queue.push_back(parent.clone());
                    }
                }
            }
        }

        Ok(result)
    }

    /// Find the nearest lowest common ancestor of nodes `a` and `b`.
    ///
    /// A node is considered a common ancestor of itself (distance 0). Returns
    /// `Ok(None)` if the two nodes share no common ancestor. Among lowest common
    /// ancestors (those that are not strict ancestors of another common ancestor),
    /// ties are broken by shortest combined distance, then max distance, then CID.
    pub fn common_ancestor(&self, a: &str, b: &str) -> Result<Option<String>, String> {
        let dist_a = self.distances_to_ancestors(a)?;
        let dist_b = self.distances_to_ancestors(b)?;

        let common: HashMap<&str, (usize, usize)> = dist_a
            .iter()
            .filter_map(|(cid, &da)| dist_b.get(cid).map(|&db| (cid.as_str(), (da, db))))
            .collect();

        if common.is_empty() {
            return Ok(None);
        }

        let mut non_lowest: HashSet<String> = HashSet::new();
        for &cid in common.keys() {
            for anc in self.ancestors(cid)? {
                if common.contains_key(anc.as_str()) {
                    non_lowest.insert(anc);
                }
            }
        }

        let best = common
            .into_iter()
            .filter(|(cid, _)| !non_lowest.contains(*cid))
            .min_by_key(|&(cid, (da, db))| (da + db, da.max(db), cid))
            .map(|(cid, _)| cid.to_string());

        Ok(best)
    }

    /// Verify the integrity of the entire DAG:
    /// 1. Every map key matches its node's stored `cid`.
    /// 2. Recomputing `compute_cid` matches the stored `cid`.
    /// 3. Every referenced parent CID exists in the DAG.
    /// 4. The graph contains no cycles.
    ///
    /// Returns `Ok(true)` if valid, or `Err(reason)` describing the first violation.
    pub fn verify_dag(&self) -> Result<bool, String> {
        for (key, node) in &self.nodes {
            if key != &node.cid {
                return Err(format!(
                    "Key/CID mismatch: key '{key}' does not match node CID '{}'",
                    node.cid
                ));
            }

            let expected = compute_cid(&node.parents, &node.payload, &node.message);
            if node.cid != expected {
                return Err(format!(
                    "CID verification failed for '{key}': expected '{expected}', got '{}'",
                    node.cid
                ));
            }

            for parent in &node.parents {
                if !self.nodes.contains_key(parent) {
                    return Err(format!(
                        "Missing parent CID '{parent}' referenced by node '{key}'"
                    ));
                }
            }
        }

        self.check_acyclic()?;
        Ok(true)
    }

    /// Verify that parent links form an acyclic graph using iterative 3-color DFS.
    fn check_acyclic(&self) -> Result<(), String> {
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum VisitState {
            Visiting,
            Visited,
        }

        let mut state: HashMap<&str, VisitState> = HashMap::with_capacity(self.nodes.len());
        for start_cid in self.nodes.keys() {
            if state.contains_key(start_cid.as_str()) {
                continue;
            }

            let mut stack: Vec<(&str, usize)> = vec![(start_cid.as_str(), 0)];
            state.insert(start_cid.as_str(), VisitState::Visiting);

            while let Some(&(current, next_idx)) = stack.last() {
                let node = self
                    .nodes
                    .get(current)
                    .ok_or_else(|| format!("Node CID not found during cycle check: {current}"))?;

                if next_idx < node.parents.len() {
                    let parent = node.parents[next_idx].as_str();
                    if let Some(top) = stack.last_mut() {
                        top.1 += 1;
                    }
                    match state.get(parent) {
                        Some(VisitState::Visiting) => {
                            return Err(format!("Cycle detected involving CID: {parent}"));
                        }
                        Some(VisitState::Visited) => {}
                        None => {
                            state.insert(parent, VisitState::Visiting);
                            stack.push((parent, 0));
                        }
                    }
                } else {
                    stack.pop();
                    state.insert(current, VisitState::Visited);
                }
            }
        }

        Ok(())
    }

    /// Return the number of nodes in the DAG.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Return `true` if the DAG contains no nodes.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Compute shortest edge distance from `start` to `start` (0) and every ancestor.
    fn distances_to_ancestors(&self, start: &str) -> Result<HashMap<String, usize>, String> {
        if !self.nodes.contains_key(start) {
            return Err(format!("Node CID not found: {start}"));
        }

        let mut distances: HashMap<String, usize> = HashMap::new();
        let mut queue: VecDeque<String> = VecDeque::new();

        distances.insert(start.to_string(), 0);
        queue.push_back(start.to_string());

        while let Some(current_cid) = queue.pop_front() {
            let next_dist = distances[&current_cid] + 1;
            if let Some(node) = self.nodes.get(&current_cid) {
                for parent in &node.parents {
                    if !distances.contains_key(parent) {
                        distances.insert(parent.clone(), next_dist);
                        queue.push_back(parent.clone());
                    }
                }
            }
        }

        Ok(distances)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_root_commit_and_empty_state() {
        let mut dag = MerkleDag::new();
        assert!(dag.is_empty());
        assert_eq!(dag.len(), 0);
        assert!(dag.verify_dag().unwrap());

        let root = dag
            .commit(vec![], json!({"init": true}), "genesis")
            .unwrap();
        assert!(!dag.is_empty());
        assert_eq!(dag.len(), 1);
        assert_eq!(root.len(), 64);

        let node = dag.get(&root).expect("root node should exist");
        assert_eq!(node.cid, root);
        assert!(node.parents.is_empty());
        assert_eq!(node.payload, json!({"init": true}));
        assert_eq!(node.message, "genesis");
        assert!(dag.verify_dag().unwrap());
    }

    #[test]
    fn test_branching_and_merge_commit() {
        let mut dag = MerkleDag::new();
        let root = dag.commit(vec![], json!({"v": 0}), "root").unwrap();
        let branch_a = dag
            .commit(vec![root.clone()], json!({"branch": "a"}), "feat-a")
            .unwrap();
        let branch_b = dag
            .commit(vec![root.clone()], json!({"branch": "b"}), "feat-b")
            .unwrap();
        let merge = dag
            .commit(
                vec![branch_a.clone(), branch_b.clone()],
                json!({"merged": true}),
                "merge a and b",
            )
            .unwrap();

        assert_eq!(dag.len(), 4);
        assert_ne!(branch_a, branch_b);

        let merge_node = dag.get(&merge).unwrap();
        assert_eq!(merge_node.parents.len(), 2);
        assert!(merge_node.parents.contains(&branch_a));
        assert!(merge_node.parents.contains(&branch_b));
        assert!(dag.verify_dag().unwrap());
    }

    #[test]
    fn test_ancestors_bfs_deduplicated() {
        let mut dag = MerkleDag::new();
        let root = dag.commit(vec![], json!({"n": 0}), "root").unwrap();
        let a = dag.commit(vec![root.clone()], json!({"n": 1}), "a").unwrap();
        let b = dag.commit(vec![root.clone()], json!({"n": 2}), "b").unwrap();
        let merge = dag
            .commit(vec![a.clone(), b.clone()], json!({"n": 3}), "merge")
            .unwrap();

        assert!(dag.ancestors(&root).unwrap().is_empty());

        let merge_ancestors = dag.ancestors(&merge).unwrap();
        assert_eq!(merge_ancestors.len(), 3);
        // Immediate parents must appear before root in BFS order.
        assert!(merge_ancestors[..2].contains(&a));
        assert!(merge_ancestors[..2].contains(&b));
        assert_eq!(merge_ancestors[2], root);

        assert!(dag.ancestors("nonexistent").is_err());
    }

    #[test]
    fn test_common_ancestor_queries() {
        let mut dag = MerkleDag::new();
        let root = dag.commit(vec![], json!({"n": "root"}), "root").unwrap();
        let a1 = dag
            .commit(vec![root.clone()], json!({"n": "a1"}), "a1")
            .unwrap();
        let a2 = dag
            .commit(vec![a1.clone()], json!({"n": "a2"}), "a2")
            .unwrap();
        let b1 = dag
            .commit(vec![root.clone()], json!({"n": "b1"}), "b1")
            .unwrap();
        let merge = dag
            .commit(vec![a1.clone(), b1.clone()], json!({"n": "m"}), "merge")
            .unwrap();
        let other_root = dag.commit(vec![], json!({"n": "other"}), "other").unwrap();

        // Sibling branches share root.
        assert_eq!(dag.common_ancestor(&a2, &b1).unwrap(), Some(root.clone()));
        // Ancestor/descendant pair resolves to the ancestor.
        assert_eq!(dag.common_ancestor(&a1, &merge).unwrap(), Some(a1.clone()));
        assert_eq!(dag.common_ancestor(&merge, &a1).unwrap(), Some(a1.clone()));
        // Same node resolves to itself.
        assert_eq!(dag.common_ancestor(&a2, &a2).unwrap(), Some(a2.clone()));
        // Disconnected histories have no common ancestor.
        assert_eq!(dag.common_ancestor(&a2, &other_root).unwrap(), None);
        // Unknown node errors.
        assert!(dag.common_ancestor("missing", &root).is_err());
        assert!(dag.common_ancestor(&root, "missing").is_err());
    }

    #[test]
    fn test_common_ancestor_prefers_lowest_over_shorter_grandparent() {
        let mut dag = MerkleDag::new();
        let r = dag.commit(vec![], json!({"id": "r"}), "r").unwrap();
        let x = dag.commit(vec![r.clone()], json!({"id": "x"}), "x").unwrap();
        let y = dag
            .commit(vec![r.clone(), x.clone()], json!({"id": "y"}), "y")
            .unwrap();
        let a = dag.commit(vec![x.clone()], json!({"id": "a"}), "a").unwrap();
        let b = dag.commit(vec![y], json!({"id": "b"}), "b").unwrap();

        // Both `r` and `x` are common ancestors; `x` is lower (descendant of `r`).
        assert_eq!(dag.common_ancestor(&a, &b).unwrap(), Some(x));
    }

    #[test]
    fn test_deterministic_cids() {
        let parents_ab = vec!["aaa".to_string(), "bbb".to_string()];
        let parents_ba = vec!["bbb".to_string(), "aaa".to_string()];

        let payload_1 = json!({
            "z": 1,
            "a": { "second": true, "first": [1, 2, 3] },
            "m": "value"
        });
        let payload_2 = json!({
            "a": { "first": [1, 2, 3], "second": true },
            "m": "value",
            "z": 1
        });

        let cid_1 = compute_cid(&parents_ab, &payload_1, "same message");
        let cid_2 = compute_cid(&parents_ba, &payload_2, "same message");
        assert_eq!(cid_1, cid_2);

        // Changing message or payload must change the CID.
        let cid_diff_msg = compute_cid(&parents_ab, &payload_1, "different message");
        let cid_diff_payload = compute_cid(&parents_ab, &json!({"z": 2}), "same message");
        assert_ne!(cid_1, cid_diff_msg);
        assert_ne!(cid_1, cid_diff_payload);

        // Re-committing identical content into a DAG is idempotent.
        let mut dag = MerkleDag::new();
        let first = dag.commit(vec![], payload_1, "initial").unwrap();
        let second = dag.commit(vec![], payload_2, "initial").unwrap();
        assert_eq!(first, second);
        assert_eq!(dag.len(), 1);
    }

    #[test]
    fn test_missing_parent_rejected() {
        let mut dag = MerkleDag::new();
        let err = dag
            .commit(vec!["deadbeef".to_string()], json!({"x": 1}), "orphan")
            .unwrap_err();
        assert!(err.contains("deadbeef"), "unexpected error: {err}");
        assert!(dag.is_empty());

        let root = dag.commit(vec![], json!({"x": 0}), "root").unwrap();
        let err = dag
            .commit(
                vec![root, "missing_parent".to_string()],
                json!({"x": 2}),
                "bad merge",
            )
            .unwrap_err();
        assert!(err.contains("missing_parent"), "unexpected error: {err}");
        assert_eq!(dag.len(), 1);
    }

    #[test]
    fn test_verify_dag_detects_tampering() {
        // 1. Payload tampering
        let mut dag = MerkleDag::new();
        let root = dag.commit(vec![], json!({"amount": 100}), "init").unwrap();
        dag.nodes.get_mut(&root).unwrap().payload = json!({"amount": 999999});
        assert!(dag.verify_dag().is_err());

        // 2. Message tampering
        let mut dag = MerkleDag::new();
        let root = dag.commit(vec![], json!({"ok": true}), "orig").unwrap();
        dag.nodes.get_mut(&root).unwrap().message = "tampered".to_string();
        assert!(dag.verify_dag().is_err());

        // 3. Key/CID mismatch
        let mut dag = MerkleDag::new();
        let root = dag.commit(vec![], json!({"ok": true}), "orig").unwrap();
        dag.nodes.get_mut(&root).unwrap().cid = "0".repeat(64);
        assert!(dag.verify_dag().is_err());

        // 4. Missing parent injected directly (with recomputed CID)
        let mut dag = MerkleDag::new();
        let fake_parents = vec!["f".repeat(64)];
        let fake_payload = json!({"orphan": true});
        let fake_msg = "orphan";
        let fake_cid = compute_cid(&fake_parents, &fake_payload, fake_msg);
        dag.nodes.insert(
            fake_cid.clone(),
            DagNode {
                cid: fake_cid,
                parents: fake_parents,
                payload: fake_payload,
                message: fake_msg.to_string(),
                timestamp: 0,
            },
        );
        assert!(dag.verify_dag().is_err());

        // 5. Two-node cycle detected directly by check_acyclic and rejected by verify_dag
        let mut dag = MerkleDag::new();
        dag.nodes.insert(
            "a".to_string(),
            DagNode {
                cid: "a".to_string(),
                parents: vec!["b".to_string()],
                payload: json!({}),
                message: "a".to_string(),
                timestamp: 0,
            },
        );
        dag.nodes.insert(
            "b".to_string(),
            DagNode {
                cid: "b".to_string(),
                parents: vec!["a".to_string()],
                payload: json!({}),
                message: "b".to_string(),
                timestamp: 0,
            },
        );
        let cycle_err = dag.check_acyclic().unwrap_err();
        assert!(
            cycle_err.contains("Cycle detected"),
            "unexpected error: {cycle_err}"
        );
        assert!(dag.verify_dag().is_err());

        // 6. Self-loop detected directly by check_acyclic
        let mut dag = MerkleDag::new();
        let payload = json!({"cycle": true});
        let msg = "loop";
        let cid = compute_cid(&[], &payload, msg);
        dag.nodes.insert(
            cid.clone(),
            DagNode {
                cid: cid.clone(),
                parents: vec![cid],
                payload,
                message: msg.to_string(),
                timestamp: 0,
            },
        );
        let self_cycle_err = dag.check_acyclic().unwrap_err();
        assert!(
            self_cycle_err.contains("Cycle detected"),
            "unexpected error: {self_cycle_err}"
        );
        assert!(dag.verify_dag().is_err());
    }
}
