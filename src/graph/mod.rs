//! Graph Module - Graph traversals using petgraph
use petgraph::algo::astar;
use petgraph::graph::{EdgeIndex, Graph, NodeIndex};
use petgraph::visit::EdgeRef;
use petgraph::Direction;
use serde::{Deserialize, Serialize};
///! Graph Module - Graph database with petgraph backend
use std::collections::{HashMap, HashSet, VecDeque};
use tokio::sync::RwLock;

/// Node data in the graph
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeData {
    pub id: String,
    pub labels: Vec<String>,
    pub properties: HashMap<String, serde_json::Value>,
}

/// Edge data in the graph
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EdgeData {
    pub relationship_type: String,
    pub properties: HashMap<String, serde_json::Value>,
}

/// Graph database backed by petgraph
pub struct GraphDb {
    graph: RwLock<Graph<NodeData, EdgeData>>,
    node_index: RwLock<HashMap<String, NodeIndex>>,
}

impl GraphDb {
    pub fn new() -> Self {
        Self {
            graph: RwLock::new(Graph::new()),
            node_index: RwLock::new(HashMap::new()),
        }
    }

    /// Create a new node
    pub async fn create_node(
        &self,
        id: &str,
        labels: Vec<String>,
        properties: HashMap<String, serde_json::Value>,
    ) -> NodeIndex {
        let node_data = NodeData {
            id: id.to_string(),
            labels,
            properties,
        };

        let mut graph = self.graph.write().await;
        let mut index = self.node_index.write().await;

        let node_idx = graph.add_node(node_data);
        index.insert(id.to_string(), node_idx);

        node_idx
    }

    /// Create an edge between two nodes
    pub async fn create_edge(
        &self,
        from_id: &str,
        to_id: &str,
        relationship_type: &str,
        properties: HashMap<String, serde_json::Value>,
    ) -> Result<EdgeIndex, String> {
        let index = self.node_index.read().await;
        let from_idx = *index
            .get(from_id)
            .ok_or(format!("Node {} not found", from_id))?;
        let to_idx = *index
            .get(to_id)
            .ok_or(format!("Node {} not found", to_id))?;
        drop(index);

        let edge_data = EdgeData {
            relationship_type: relationship_type.to_string(),
            properties,
        };

        let mut graph = self.graph.write().await;
        Ok(graph.add_edge(from_idx, to_idx, edge_data))
    }

    /// Get node by ID
    pub async fn get_node(&self, id: &str) -> Option<NodeData> {
        let index = self.node_index.read().await;
        let node_idx = *index.get(id)?;
        drop(index);

        let graph = self.graph.read().await;
        graph.node_weight(node_idx).cloned()
    }

    /// Find shortest path between two nodes
    pub async fn shortest_path(&self, from_id: &str, to_id: &str) -> Result<Vec<String>, String> {
        let index = self.node_index.read().await;
        let from_idx = *index
            .get(from_id)
            .ok_or(format!("Node {} not found", from_id))?;
        let to_idx = *index
            .get(to_id)
            .ok_or(format!("Node {} not found", to_id))?;
        drop(index);

        if from_id == to_id {
            return Ok(vec![from_id.to_string()]);
        }

        let graph = self.graph.read().await;
        let (_, path_indices) = astar(&*graph, from_idx, |finish| finish == to_idx, |_| 1, |_| 0)
            .ok_or_else(|| "No path found".to_string())?;

        let path = path_indices
            .into_iter()
            .filter_map(|idx| graph.node_weight(idx).map(|node| node.id.clone()))
            .collect();

        Ok(path)
    }

    /// Get neighbors of a node up to a certain depth (excluding the start node)
    pub async fn neighbors(&self, id: &str, depth: usize) -> Result<Vec<NodeData>, String> {
        let index = self.node_index.read().await;
        let start_idx = *index.get(id).ok_or(format!("Node {} not found", id))?;
        drop(index);

        let graph = self.graph.read().await;
        let mut visited_nodes = Vec::new();
        let mut seen = HashSet::new();
        let mut queue = VecDeque::new();

        seen.insert(start_idx);
        queue.push_back((start_idx, 0));

        while let Some((curr, dist)) = queue.pop_front() {
            if dist >= depth {
                continue;
            }

            for next in graph.neighbors_directed(curr, Direction::Outgoing) {
                if seen.insert(next) {
                    if let Some(node_data) = graph.node_weight(next) {
                        visited_nodes.push(node_data.clone());
                    }
                    queue.push_back((next, dist + 1));
                }
            }
        }

        Ok(visited_nodes)
    }

    /// Traverse outgoing edges from a node
    pub async fn outgoing_edges(&self, id: &str) -> Result<Vec<(String, EdgeData)>, String> {
        let index = self.node_index.read().await;
        let node_idx = *index.get(id).ok_or(format!("Node {} not found", id))?;
        drop(index);

        let graph = self.graph.read().await;
        let mut edges = Vec::new();

        for edge_ref in graph.edges_directed(node_idx, Direction::Outgoing) {
            let target_node = graph.node_weight(edge_ref.target()).unwrap();
            edges.push((target_node.id.clone(), edge_ref.weight().clone()));
        }

        Ok(edges)
    }

    /// Count nodes
    pub async fn node_count(&self) -> usize {
        let graph = self.graph.read().await;
        graph.node_count()
    }

    /// Count edges
    pub async fn edge_count(&self) -> usize {
        let graph = self.graph.read().await;
        graph.edge_count()
    }

    /// Query nodes by label
    pub async fn nodes_with_label(&self, label: &str) -> Vec<NodeData> {
        let graph = self.graph.read().await;
        graph
            .node_weights()
            .filter(|node| node.labels.contains(&label.to_string()))
            .cloned()
            .collect()
    }

    /// Query nodes by property
    pub async fn nodes_with_property(&self, key: &str, value: &serde_json::Value) -> Vec<NodeData> {
        let graph = self.graph.read().await;
        graph
            .node_weights()
            .filter(|node| node.properties.get(key) == Some(value))
            .cloned()
            .collect()
    }

    /// Delete a node and its edges
    pub async fn delete_node(&self, id: &str) -> Result<(), String> {
        let mut index = self.node_index.write().await;
        let node_idx = index.remove(id).ok_or(format!("Node {} not found", id))?;

        let mut graph = self.graph.write().await;
        graph.remove_node(node_idx);

        Ok(())
    }

    /// Get all nodes and edges for visualization
    pub async fn dump_graph(&self) -> (Vec<NodeData>, Vec<(String, String, EdgeData)>) {
        let graph = self.graph.read().await;

        let nodes: Vec<NodeData> = graph.node_weights().cloned().collect();
        let mut edges = Vec::new();

        for edge_ref in graph.edge_references() {
            let source_node = graph.node_weight(edge_ref.source()).unwrap();
            let target_node = graph.node_weight(edge_ref.target()).unwrap();
            edges.push((
                source_node.id.clone(),
                target_node.id.clone(),
                edge_ref.weight().clone(),
            ));
        }

        (nodes, edges)
    }

    /// Run PageRank algorithm (Simplified)
    pub async fn pagerank(&self, damping_factor: f64, iterations: usize) -> HashMap<String, f64> {
        let graph = self.graph.read().await;
        // Petgraph doesn't have built-in PageRank in simple algo module usually, so we implement simple one
        let mut ranks: HashMap<NodeIndex, f64> = HashMap::new();
        let node_count = graph.node_count();
        let initial_rank = 1.0 / node_count as f64;

        for node in graph.node_indices() {
            ranks.insert(node, initial_rank);
        }

        for _ in 0..iterations {
            let mut new_ranks = HashMap::new();
            for node in graph.node_indices() {
                let mut sum = 0.0;
                // Incoming edges
                for edge in graph.edges_directed(node, Direction::Incoming) {
                    let source = edge.source();
                    let source_rank = ranks.get(&source).unwrap_or(&0.0);
                    let out_degree = graph
                        .neighbors_directed(source, Direction::Outgoing)
                        .count();
                    sum += source_rank / out_degree as f64;
                }
                let rank = (1.0 - damping_factor) / node_count as f64 + damping_factor * sum;
                new_ranks.insert(node, rank);
            }
            ranks = new_ranks;
        }

        let mut result = HashMap::new();
        for (node_idx, rank) in ranks {
            if let Some(node_data) = graph.node_weight(node_idx) {
                result.insert(node_data.id.clone(), rank);
            }
        }
        result
    }

    /// Execute a SQL query on `engine`, join each row on `join_column` to graph nodes,
    /// and attach reachable neighbors (optionally filtered by outgoing `edge_type`).
    pub async fn hybrid_sql_graph_join(
        &self,
        sql: &str,
        join_column: &str,
        edge_type: Option<&str>,
        depth: usize,
        engine: &crate::engine::MiracleEngine,
    ) -> Result<Vec<serde_json::Value>, String> {
        let df = engine.query(sql).await.map_err(|e| e.to_string())?;
        let batches = df.collect().await.map_err(|e| e.to_string())?;
        let rows = batches_to_json_rows(&batches)?;

        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            let join_key = row.get(join_column).and_then(json_value_to_join_key);
            let (node, neighbors) = if let Some(key) = join_key {
                match self.get_node(&key).await {
                    Some(node_data) => {
                        let neighbor_nodes = match edge_type {
                            Some(rel) => self
                                .neighbors_with_edge_type(&key, rel, depth)
                                .await
                                .unwrap_or_default(),
                            None => self.neighbors(&key, depth).await.unwrap_or_default(),
                        };
                        (Some(node_data), neighbor_nodes)
                    }
                    None => (None, Vec::new()),
                }
            } else {
                (None, Vec::new())
            };

            results.push(serde_json::json!({
                "row": row,
                "node": node,
                "neighbors": neighbors,
            }));
        }

        Ok(results)
    }

    async fn neighbors_with_edge_type(
        &self,
        id: &str,
        edge_type: &str,
        depth: usize,
    ) -> Result<Vec<NodeData>, String> {
        if depth == 0 {
            return Ok(Vec::new());
        }

        let index = self.node_index.read().await;
        let start_idx = *index.get(id).ok_or(format!("Node {} not found", id))?;
        drop(index);

        let graph = self.graph.read().await;
        let mut visited_nodes = Vec::new();
        let mut seen = HashSet::new();
        let mut queue = VecDeque::new();

        seen.insert(start_idx);
        queue.push_back((start_idx, 0));

        while let Some((curr, dist)) = queue.pop_front() {
            if dist >= depth {
                continue;
            }

            for edge_ref in graph.edges_directed(curr, Direction::Outgoing) {
                if edge_ref.weight().relationship_type == edge_type {
                    let next = edge_ref.target();
                    if seen.insert(next) {
                        if let Some(node_data) = graph.node_weight(next) {
                            visited_nodes.push(node_data.clone());
                        }
                        queue.push_back((next, dist + 1));
                    }
                }
            }
        }

        Ok(visited_nodes)
    }

    /// Execute a Cypher-like query supporting basic MATCH/WHERE and relationship patterns.
    pub async fn execute_cypher(&self, query: &str) -> Result<Vec<NodeData>, String> {
        let unsupported = || Err(format!("Unsupported query syntax: {}", query));
        let trimmed = query.trim().trim_end_matches(';').trim();

        let Some(after_match) = strip_ci_prefix(trimmed, "MATCH") else {
            return unsupported();
        };
        if !after_match.starts_with(char::is_whitespace) {
            return unsupported();
        }
        let body = after_match.trim();

        // Relationship pattern: MATCH (a)-[:REL]->(b) or MATCH (a:Label)-[:REL]->(b)
        if let Some((src, rel_type, dst)) = parse_rel_pattern(body) {
            let index = self.node_index.read().await;
            let graph = self.graph.read().await;

            let source_indices: Vec<NodeIndex> = if let Some(ref id_filter) = src.id_filter {
                index.get(id_filter).copied().into_iter().collect()
            } else if let Some(label) = src.label {
                graph
                    .node_indices()
                    .filter(|&idx| {
                        graph
                            .node_weight(idx)
                            .map(|n| n.labels.iter().any(|l| l == label))
                            .unwrap_or(false)
                    })
                    .collect()
            } else if let Some(var) = src.var {
                if let Some(&idx) = index.get(var) {
                    vec![idx]
                } else {
                    graph.node_indices().collect()
                }
            } else {
                graph.node_indices().collect()
            };

            let mut seen_targets = HashSet::new();
            let mut results = Vec::new();
            for src_idx in source_indices {
                for edge_ref in graph.edges_directed(src_idx, Direction::Outgoing) {
                    if edge_ref.weight().relationship_type == rel_type {
                        let target_idx = edge_ref.target();
                        if let Some(target_node) = graph.node_weight(target_idx) {
                            if let Some(dst_label) = dst.label {
                                if !target_node.labels.iter().any(|l| l == dst_label) {
                                    continue;
                                }
                            }
                            if seen_targets.insert(target_idx) {
                                results.push(target_node.clone());
                            }
                        }
                    }
                }
            }
            return Ok(results);
        }

        // Node pattern with optional WHERE equality filter
        if let Some((node_part, where_part)) = split_ci_keyword(body, "WHERE") {
            let Ok(node) = parse_node_pattern(node_part) else {
                return unsupported();
            };
            let Ok((where_var, prop, val)) = parse_where_eq(where_part) else {
                return unsupported();
            };
            if node.id_filter.is_some() {
                return unsupported();
            }
            if let Some(node_var) = node.var {
                if node_var != where_var {
                    return unsupported();
                }
            }
            return if let Some(label) = node.label {
                let nodes = self.nodes_with_label(label).await;
                Ok(nodes
                    .into_iter()
                    .filter(|n| n.properties.get(prop) == Some(&val))
                    .collect())
            } else {
                Ok(self.nodes_with_property(prop, &val).await)
            };
        }

        // Simple node pattern: MATCH (n:Label) or MATCH (n)
        let Ok(node) = parse_node_pattern(body) else {
            return unsupported();
        };
        if node.id_filter.is_some() {
            return unsupported();
        }
        if let Some(label) = node.label {
            Ok(self.nodes_with_label(label).await)
        } else {
            let graph = self.graph.read().await;
            Ok(graph.node_weights().cloned().collect())
        }
    }
}

struct NodePattern<'a> {
    var: Option<&'a str>,
    label: Option<&'a str>,
    id_filter: Option<String>,
}

fn strip_ci_prefix<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() >= prefix.len()
        && s.is_char_boundary(prefix.len())
        && s[..prefix.len()].eq_ignore_ascii_case(prefix)
    {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

fn split_ci_keyword<'a>(s: &'a str, keyword: &str) -> Option<(&'a str, &'a str)> {
    let bytes = s.as_bytes();
    let kw_len = keyword.len();
    if bytes.len() < kw_len + 2 {
        return None;
    }
    for i in 0..=bytes.len() - kw_len {
        if s.is_char_boundary(i)
            && s.is_char_boundary(i + kw_len)
            && s[i..i + kw_len].eq_ignore_ascii_case(keyword)
            && i > 0
            && bytes[i - 1].is_ascii_whitespace()
            && i + kw_len < bytes.len()
            && bytes[i + kw_len].is_ascii_whitespace()
        {
            return Some((s[..i].trim(), s[i + kw_len..].trim()));
        }
    }
    None
}

fn parse_cypher_value(raw: &str) -> Result<serde_json::Value, String> {
    let s = raw.trim();
    if s.len() >= 2
        && ((s.starts_with('\'') && s.ends_with('\''))
            || (s.starts_with('"') && s.ends_with('"')))
    {
        return Ok(serde_json::Value::String(s[1..s.len() - 1].to_string()));
    }
    if s.eq_ignore_ascii_case("true") {
        return Ok(serde_json::Value::Bool(true));
    }
    if s.eq_ignore_ascii_case("false") {
        return Ok(serde_json::Value::Bool(false));
    }
    if s.eq_ignore_ascii_case("null") {
        return Ok(serde_json::Value::Null);
    }
    if let Ok(i) = s.parse::<i64>() {
        return Ok(serde_json::Value::Number(i.into()));
    }
    if let Ok(f) = s.parse::<f64>() {
        if let Some(n) = serde_json::Number::from_f64(f) {
            return Ok(serde_json::Value::Number(n));
        }
    }
    Err(format!("invalid literal value: {}", s))
}

fn parse_node_pattern(raw: &str) -> Result<NodePattern<'_>, String> {
    let inner = raw
        .trim()
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(|| "invalid node pattern".to_string())?
        .trim();

    if inner.contains('(') || inner.contains(')') {
        return Err("nested or multiple node patterns".to_string());
    }

    if inner.is_empty() {
        return Ok(NodePattern {
            var: None,
            label: None,
            id_filter: None,
        });
    }

    let (head, id_filter) = if let Some(brace_start) = inner.find('{') {
        let brace_end = inner
            .rfind('}')
            .ok_or_else(|| "unclosed brace".to_string())?;
        if brace_end <= brace_start || !inner[brace_end + 1..].trim().is_empty() {
            return Err("invalid braces".to_string());
        }
        let props_str = inner[brace_start + 1..brace_end].trim();
        let (k, v) = props_str
            .split_once(':')
            .ok_or_else(|| "invalid property filter".to_string())?;
        if k.trim() != "id" {
            return Err("only id property filter supported".to_string());
        }
        let parsed = parse_cypher_value(v.trim())?;
        let id_str = parsed
            .as_str()
            .ok_or_else(|| "id filter must be a string".to_string())?
            .to_string();
        (inner[..brace_start].trim(), Some(id_str))
    } else {
        (inner, None)
    };

    let (var, label) = if let Some((v, l)) = head.split_once(':') {
        let v = v.trim();
        let l = l.trim();
        if l.is_empty() || l.contains(char::is_whitespace) || v.contains(char::is_whitespace) {
            return Err("invalid label pattern".to_string());
        }
        (if v.is_empty() { None } else { Some(v) }, Some(l))
    } else if head.is_empty() {
        (None, None)
    } else if head.contains(char::is_whitespace) {
        return Err("invalid variable pattern".to_string());
    } else {
        (Some(head), None)
    };

    Ok(NodePattern {
        var,
        label,
        id_filter,
    })
}

fn parse_rel_pattern(pattern: &str) -> Option<(NodePattern<'_>, &str, NodePattern<'_>)> {
    let (src_part, rest) = pattern.split_once("-[")?;
    let (rel_part, dst_part) = rest.split_once("]->")?;
    let src = parse_node_pattern(src_part).ok()?;
    let dst = parse_node_pattern(dst_part).ok()?;
    let (_, rel_type) = rel_part.split_once(':')?;
    let rel_type = rel_type.trim();
    if rel_type.is_empty() || rel_type.contains(char::is_whitespace) {
        return None;
    }
    Some((src, rel_type, dst))
}

fn parse_where_eq(where_clause: &str) -> Result<(&str, &str, serde_json::Value), String> {
    let (lhs, rhs) = where_clause
        .split_once('=')
        .ok_or_else(|| "expected '=' in WHERE clause".to_string())?;
    let lhs = lhs.trim();
    let (var, prop) = lhs
        .split_once('.')
        .ok_or_else(|| "expected var.prop in WHERE clause".to_string())?;
    let var = var.trim();
    let prop = prop.trim();
    if var.is_empty()
        || prop.is_empty()
        || var.contains(char::is_whitespace)
        || prop.contains(char::is_whitespace)
        || prop.contains('.')
    {
        return Err("invalid property reference in WHERE clause".to_string());
    }
    let val = parse_cypher_value(rhs)?;
    Ok((var, prop, val))
}

fn batches_to_json_rows(
    batches: &[arrow::record_batch::RecordBatch],
) -> Result<Vec<serde_json::Value>, String> {
    let refs: Vec<&arrow::record_batch::RecordBatch> =
        batches.iter().filter(|b| b.num_rows() > 0).collect();
    if refs.is_empty() {
        return Ok(Vec::new());
    }
    let mut buf = Vec::new();
    let mut writer = arrow::json::ArrayWriter::new(&mut buf);
    writer.write_batches(&refs).map_err(|e| e.to_string())?;
    writer.finish().map_err(|e| e.to_string())?;
    serde_json::from_slice(&buf).map_err(|e| e.to_string())
}

fn json_value_to_join_key(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

impl Default for GraphDb {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_graph_basic() {
        let db = GraphDb::new();

        // Create nodes
        let mut props = HashMap::new();
        props.insert(
            "name".to_string(),
            serde_json::Value::String("Alice".to_string()),
        );
        db.create_node("alice", vec!["Person".to_string()], props.clone())
            .await;

        props.insert(
            "name".to_string(),
            serde_json::Value::String("Bob".to_string()),
        );
        db.create_node("bob", vec!["Person".to_string()], props)
            .await;

        // Create edge
        let edge_props = HashMap::new();
        db.create_edge("alice", "bob", "KNOWS", edge_props)
            .await
            .unwrap();

        // Test retrieval
        let alice = db.get_node("alice").await.unwrap();
        assert_eq!(alice.labels, vec!["Person"]);

        // Test counts
        assert_eq!(db.node_count().await, 2);
        assert_eq!(db.edge_count().await, 1);
    }

    #[tokio::test]
    async fn test_graph_traversal() {
        let db = GraphDb::new();

        db.create_node("a", vec![], HashMap::new()).await;
        db.create_node("b", vec![], HashMap::new()).await;
        db.create_node("c", vec![], HashMap::new()).await;

        db.create_edge("a", "b", "REL", HashMap::new())
            .await
            .unwrap();
        db.create_edge("b", "c", "REL", HashMap::new())
            .await
            .unwrap();

        let neighbors = db.neighbors("a", 2).await.unwrap();
        assert!(neighbors.len() >= 1);
    }

    #[tokio::test]
    async fn test_shortest_path_reconstructs_all_hops() {
        let db = GraphDb::new();

        for id in ["a", "b", "c", "d", "isolated"] {
            db.create_node(id, vec![], HashMap::new()).await;
        }
        db.create_edge("a", "b", "NEXT", HashMap::new())
            .await
            .unwrap();
        db.create_edge("b", "c", "NEXT", HashMap::new())
            .await
            .unwrap();
        db.create_edge("c", "d", "NEXT", HashMap::new())
            .await
            .unwrap();

        let path = db.shortest_path("a", "d").await.unwrap();
        assert_eq!(path, vec!["a", "b", "c", "d"]);

        let self_path = db.shortest_path("a", "a").await.unwrap();
        assert_eq!(self_path, vec!["a"]);

        let err = db.shortest_path("a", "isolated").await;
        assert_eq!(err, Err("No path found".to_string()));
    }

    #[tokio::test]
    async fn test_neighbors_respects_true_bfs_depth() {
        let db = GraphDb::new();

        for id in ["a", "b1", "b2", "b3", "c1"] {
            db.create_node(id, vec![], HashMap::new()).await;
        }
        db.create_edge("a", "b1", "REL", HashMap::new())
            .await
            .unwrap();
        db.create_edge("a", "b2", "REL", HashMap::new())
            .await
            .unwrap();
        db.create_edge("a", "b3", "REL", HashMap::new())
            .await
            .unwrap();
        db.create_edge("b1", "c1", "REL", HashMap::new())
            .await
            .unwrap();

        let depth0 = db.neighbors("a", 0).await.unwrap();
        assert!(depth0.is_empty());

        let mut depth1: Vec<String> = db
            .neighbors("a", 1)
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        depth1.sort();
        assert_eq!(depth1, vec!["b1", "b2", "b3"]);

        let mut depth2: Vec<String> = db
            .neighbors("a", 2)
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        depth2.sort();
        assert_eq!(depth2, vec!["b1", "b2", "b3", "c1"]);
    }

    #[tokio::test]
    async fn test_execute_cypher_patterns() {
        let db = GraphDb::new();

        let mut alice_props = HashMap::new();
        alice_props.insert("name".to_string(), serde_json::json!("Alice"));
        alice_props.insert("age".to_string(), serde_json::json!(30));
        alice_props.insert("active".to_string(), serde_json::json!(true));
        db.create_node("alice", vec!["Person".to_string()], alice_props)
            .await;

        let mut bob_props = HashMap::new();
        bob_props.insert("name".to_string(), serde_json::json!("Bob"));
        bob_props.insert("age".to_string(), serde_json::json!(25));
        bob_props.insert("active".to_string(), serde_json::json!(false));
        db.create_node("bob", vec!["Person".to_string()], bob_props)
            .await;

        let mut acme_props = HashMap::new();
        acme_props.insert("name".to_string(), serde_json::json!("Acme"));
        db.create_node("acme", vec!["Company".to_string()], acme_props)
            .await;

        db.create_edge("alice", "bob", "KNOWS", HashMap::new())
            .await
            .unwrap();
        db.create_edge("bob", "acme", "WORKS_AT", HashMap::new())
            .await
            .unwrap();

        // Label match (case-insensitive + trailing semicolon)
        let mut persons: Vec<String> = db
            .execute_cypher("match (n:Person);")
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        persons.sort();
        assert_eq!(persons, vec!["alice", "bob"]);

        // Label + WHERE property equality (string, numeric, bool)
        let res = db
            .execute_cypher("MATCH (n:Person) WHERE n.name = 'Alice'")
            .await
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].id, "alice");

        let res = db
            .execute_cypher("MATCH (n:Person) where n.age = 25;")
            .await
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].id, "bob");

        let res = db
            .execute_cypher("MATCH (n:Person) WHERE n.active = true")
            .await
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].id, "alice");

        // Unlabeled WHERE property equality
        let res = db
            .execute_cypher("MATCH (n) WHERE n.name = 'Acme'")
            .await
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].id, "acme");

        // Relationship patterns
        let res = db
            .execute_cypher("MATCH (a)-[:KNOWS]->(b)")
            .await
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].id, "bob");

        let res = db
            .execute_cypher("MATCH (a:Person)-[:WORKS_AT]->(b)")
            .await
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].id, "acme");

        let res = db
            .execute_cypher("MATCH (alice)-[:KNOWS]->(b)")
            .await
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].id, "bob");

        let res = db
            .execute_cypher("MATCH (bob)-[:KNOWS]->(b)")
            .await
            .unwrap();
        assert!(res.is_empty());

        // Match all
        let all = db.execute_cypher("MATCH (n)").await.unwrap();
        assert_eq!(all.len(), 3);

        // Unsupported syntax
        let err = db.execute_cypher("DELETE (n)").await;
        assert!(err.unwrap_err().starts_with("Unsupported query syntax:"));
    }

    #[tokio::test]
    async fn test_hybrid_sql_graph_join_with_engine() {
        use crate::engine::{EngineConfig, MiracleEngine};
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use datafusion::datasource::MemTable;
        use std::sync::Arc;
        use tempfile::TempDir;

        let temp_dir = TempDir::new().unwrap();
        let engine = MiracleEngine::with_config(EngineConfig {
            data_dir: temp_dir.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Utf8, false),
            Field::new("customer_id", DataType::Utf8, false),
            Field::new("amount", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["o1", "o2", "o3"])),
                Arc::new(StringArray::from(vec!["cust_1", "cust_2", "cust_missing"])),
                Arc::new(Int64Array::from(vec![100, 250, 50])),
            ],
        )
        .unwrap();
        let orders = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("orders", Arc::new(orders))
            .unwrap();

        let db = GraphDb::new();
        db.create_node("cust_1", vec!["Customer".to_string()], HashMap::new())
            .await;
        db.create_node("cust_2", vec!["Customer".to_string()], HashMap::new())
            .await;
        db.create_node("prod_a", vec!["Product".to_string()], HashMap::new())
            .await;
        db.create_node("prod_b", vec!["Product".to_string()], HashMap::new())
            .await;
        db.create_node("region_west", vec!["Region".to_string()], HashMap::new())
            .await;
        db.create_edge("cust_1", "prod_a", "BOUGHT", HashMap::new())
            .await
            .unwrap();
        db.create_edge("cust_1", "region_west", "IN_REGION", HashMap::new())
            .await
            .unwrap();
        db.create_edge("prod_a", "prod_b", "BOUGHT", HashMap::new())
            .await
            .unwrap();
        db.create_edge("cust_2", "prod_b", "BOUGHT", HashMap::new())
            .await
            .unwrap();

        // Depth 1 filtered by BOUGHT edge type
        let joined = db
            .hybrid_sql_graph_join(
                "SELECT order_id, customer_id, amount FROM orders ORDER BY order_id",
                "customer_id",
                Some("BOUGHT"),
                1,
                &engine,
            )
            .await
            .unwrap();

        assert_eq!(joined.len(), 3);
        assert_eq!(joined[0]["row"]["order_id"], "o1");
        assert_eq!(joined[0]["row"]["amount"], 100);
        assert_eq!(joined[0]["node"]["id"], "cust_1");
        let n0: Vec<&str> = joined[0]["neighbors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["id"].as_str().unwrap())
            .collect();
        assert_eq!(n0, vec!["prod_a"]);

        assert_eq!(joined[1]["row"]["order_id"], "o2");
        assert_eq!(joined[1]["node"]["id"], "cust_2");
        let n1: Vec<&str> = joined[1]["neighbors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["id"].as_str().unwrap())
            .collect();
        assert_eq!(n1, vec!["prod_b"]);

        assert_eq!(joined[2]["row"]["order_id"], "o3");
        assert!(joined[2]["node"].is_null());
        assert!(joined[2]["neighbors"].as_array().unwrap().is_empty());

        // Depth 2 filtered by BOUGHT follows multi-hop BOUGHT edges
        let joined_d2 = db
            .hybrid_sql_graph_join(
                "SELECT order_id, customer_id FROM orders WHERE order_id = 'o1'",
                "customer_id",
                Some("BOUGHT"),
                2,
                &engine,
            )
            .await
            .unwrap();
        let n_d2: Vec<&str> = joined_d2[0]["neighbors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["id"].as_str().unwrap())
            .collect();
        assert_eq!(n_d2, vec!["prod_a", "prod_b"]);

        // Unfiltered depth 1 returns neighbors across all edge types
        let joined_all = db
            .hybrid_sql_graph_join(
                "SELECT order_id, customer_id FROM orders WHERE order_id = 'o1'",
                "customer_id",
                None,
                1,
                &engine,
            )
            .await
            .unwrap();
        let mut n_all: Vec<&str> = joined_all[0]["neighbors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["id"].as_str().unwrap())
            .collect();
        n_all.sort();
        assert_eq!(n_all, vec!["prod_a", "region_west"]);

        // Numeric join key converts to string node id
        db.create_node("100", vec!["Tier".to_string()], HashMap::new())
            .await;
        let joined_num = db
            .hybrid_sql_graph_join(
                "SELECT order_id, amount FROM orders WHERE order_id = 'o1'",
                "amount",
                None,
                1,
                &engine,
            )
            .await
            .unwrap();
        assert_eq!(joined_num[0]["node"]["id"], "100");
    }
}
