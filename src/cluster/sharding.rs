//! Consistent hash ring sharding and query routing

use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};

const DEFAULT_VNODES_PER_NODE: usize = 64;

fn hash_key(value: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

/// Consistent hash ring with virtual nodes for shard and node assignment
#[derive(Debug, Clone)]
pub struct ConsistentHashRing {
    ring: BTreeMap<u64, String>,
    nodes: Vec<String>,
    vnodes_per_node: usize,
}

impl ConsistentHashRing {
    pub fn new(num_shards: usize) -> Self {
        let mut ring = Self::with_vnodes(DEFAULT_VNODES_PER_NODE);
        for i in 0..num_shards.max(1) {
            ring.add_node(&format!("shard-{}", i));
        }
        ring
    }

    pub fn with_vnodes(vnodes_per_node: usize) -> Self {
        Self {
            ring: BTreeMap::new(),
            nodes: Vec::new(),
            vnodes_per_node: vnodes_per_node.max(1),
        }
    }

    pub fn add_node(&mut self, node_id: &str) {
        if self.nodes.iter().any(|n| n == node_id) {
            return;
        }
        self.nodes.push(node_id.to_string());
        for vnode in 0..self.vnodes_per_node {
            let vnode_key = format!("{}#{}", node_id, vnode);
            self.ring.insert(hash_key(&vnode_key), node_id.to_string());
        }
    }

    pub fn remove_node(&mut self, node_id: &str) -> bool {
        let Some(pos) = self.nodes.iter().position(|n| n == node_id) else {
            return false;
        };
        self.nodes.remove(pos);
        self.ring.retain(|_, v| v != node_id);
        true
    }

    pub fn get_node(&self, key: &str) -> Option<&str> {
        if self.ring.is_empty() {
            return None;
        }
        let hash = hash_key(key);
        self.ring
            .range(hash..)
            .next()
            .map(|(_, node)| node.as_str())
            .or_else(|| self.ring.values().next().map(|node| node.as_str()))
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn rebalance_plan<'a>(
        &self,
        keys: &[&'a str],
        new_ring: &ConsistentHashRing,
    ) -> Vec<(&'a str, String, String)> {
        let mut moves = Vec::new();
        for &key in keys {
            if let (Some(old_node), Some(new_node)) = (self.get_node(key), new_ring.get_node(key)) {
                if old_node != new_node {
                    moves.push((key, old_node.to_string(), new_node.to_string()));
                }
            }
        }
        moves
    }

    pub fn get_shard(&self, key: &str) -> usize {
        let Some(node) = self.get_node(key) else {
            return 0;
        };
        if let Some(idx) = node
            .strip_prefix("shard-")
            .and_then(|s| s.parse::<usize>().ok())
        {
            return idx;
        }
        self.nodes.iter().position(|n| n == node).unwrap_or(0)
    }
}

/// A routed query plan
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutedQuery {
    pub sql: String,
    pub target_shards: Vec<usize>,
    pub is_broadcast: bool,
}

/// Routes queries to appropriate shards
pub struct QueryRouter {
    ring: ConsistentHashRing,
    num_shards: usize,
}

impl QueryRouter {
    pub fn new(num_shards: usize) -> Self {
        Self {
            ring: ConsistentHashRing::new(num_shards),
            num_shards,
        }
    }

    pub fn route_query(&self, sql: &str) -> Result<RoutedQuery, String> {
        let shard_key = Self::extract_shard_key(sql);

        if let Some(key) = shard_key {
            let shard = self.ring.get_shard(&key);
            Ok(RoutedQuery {
                sql: sql.to_string(),
                target_shards: vec![shard],
                is_broadcast: false,
            })
        } else {
            // No shard key — broadcast to all shards (aggregates, full scans)
            Ok(RoutedQuery {
                sql: sql.to_string(),
                target_shards: (0..self.num_shards).collect(),
                is_broadcast: true,
            })
        }
    }

    /// Extract shard key value from WHERE id = 'value' or WHERE id = value
    fn extract_shard_key(sql: &str) -> Option<String> {
        let lower = sql.to_lowercase();
        let id_pos = lower.find(" id = ")?;
        let after = sql[id_pos + 6..].trim_start();
        if after.starts_with('\'') {
            let end = after[1..].find('\'')?;
            Some(after[1..=end].to_string())
        } else {
            let end = after
                .find(|c: char| !c.is_alphanumeric() && c != '-' && c != '_')
                .unwrap_or(after.len());
            if end > 0 {
                Some(after[..end].to_string())
            } else {
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shard_key_for_string() {
        let ring = ConsistentHashRing::new(3);
        let shard = ring.get_shard("user_123");
        assert!(shard < 3, "shard index should be < num_shards");
    }

    #[test]
    fn test_same_key_same_shard() {
        let ring = ConsistentHashRing::new(4);
        let s1 = ring.get_shard("stable_key");
        let s2 = ring.get_shard("stable_key");
        assert_eq!(s1, s2, "same key must map to same shard");
    }

    #[test]
    fn test_different_keys_distributed() {
        let ring = ConsistentHashRing::new(4);
        let shards: std::collections::HashSet<usize> = (0..100)
            .map(|i| ring.get_shard(&format!("key_{}", i)))
            .collect();
        assert!(
            shards.len() > 1,
            "keys should distribute across multiple shards"
        );
    }

    #[test]
    fn test_query_router_select() {
        let router = QueryRouter::new(2);
        let plan = router.route_query("SELECT * FROM users WHERE id = '42'");
        assert!(plan.is_ok());
        let plan = plan.unwrap();
        assert!(!plan.target_shards.is_empty());
    }

    #[test]
    fn test_query_router_broadcast() {
        let router = QueryRouter::new(3);
        let plan = router.route_query("SELECT COUNT(*) FROM users").unwrap();
        assert_eq!(
            plan.target_shards.len(),
            3,
            "aggregate without shard key should broadcast"
        );
    }

    #[test]
    fn test_consistent_hash_minimal_key_movement() {
        let mut ring = ConsistentHashRing::with_vnodes(64);
        ring.add_node("node-0");
        ring.add_node("node-1");
        ring.add_node("node-2");
        assert_eq!(ring.node_count(), 3);

        let keys: Vec<String> = (0..1000).map(|i| format!("key_{}", i)).collect();
        let before: Vec<String> = keys
            .iter()
            .map(|k| ring.get_node(k).expect("non-empty ring").to_string())
            .collect();

        ring.add_node("node-3");
        assert_eq!(ring.node_count(), 4);

        let moved = keys
            .iter()
            .zip(before.iter())
            .filter(|(k, old)| ring.get_node(k) != Some(old.as_str()))
            .count();

        assert!(moved > 0, "adding a 4th node should move some keys");
        assert!(
            moved < 500,
            "expected far fewer than 75% (750) of keys to move, got {}/1000",
            moved
        );
    }

    #[test]
    fn test_rebalance_plan_reports_only_moved_keys() {
        let old_ring = ConsistentHashRing::new(3);
        let mut new_ring = old_ring.clone();
        new_ring.add_node("shard-3");

        let key_strings: Vec<String> = (0..200).map(|i| format!("item_{}", i)).collect();
        let keys: Vec<&str> = key_strings.iter().map(|s| s.as_str()).collect();

        let no_op_plan = old_ring.rebalance_plan(&keys, &old_ring);
        assert!(no_op_plan.is_empty(), "identical rings must have no moves");

        let plan = old_ring.rebalance_plan(&keys, &new_ring);
        let expected_moves = keys
            .iter()
            .filter(|k| old_ring.get_node(k) != new_ring.get_node(k))
            .count();

        assert_eq!(plan.len(), expected_moves);
        assert!(!plan.is_empty());
        assert!(plan.len() < keys.len());

        for (key, old_owner, new_owner) in &plan {
            assert_ne!(old_owner, new_owner);
            assert_eq!(old_ring.get_node(key), Some(old_owner.as_str()));
            assert_eq!(new_ring.get_node(key), Some(new_owner.as_str()));
        }

        assert!(new_ring.remove_node("shard-3"));
        assert!(!new_ring.remove_node("shard-3"));
        assert_eq!(new_ring.node_count(), 3);
        assert!(old_ring.rebalance_plan(&keys, &new_ring).is_empty());
    }
}
