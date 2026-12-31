//! Advanced Index Implementations
//!
//! Provides expression (functional) indexes, covering (index-only scan) B-tree indexes,
//! and a 2D recursive spatial quadtree index.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::ops::Bound;

/// Maximum recursion depth for [`QuadTree`] subdivision.
pub const MAX_QUADTREE_DEPTH: usize = 12;

/// Built-in canonicalization strategies for [`ExpressionIndex`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExpressionNormalizer {
    /// Convert input to lowercase (e.g. `LOWER(email)`).
    Lower,
    /// Trim leading and trailing whitespace (e.g. `TRIM(code)`).
    Trim,
    /// Extract the 4-digit leading year component (e.g. `YEAR(created_at)`).
    Year,
}

impl ExpressionNormalizer {
    /// Apply this normalizer to a raw string value.
    pub fn apply(&self, raw: &str) -> String {
        match self {
            ExpressionNormalizer::Lower => raw.to_lowercase(),
            ExpressionNormalizer::Trim => raw.trim().to_string(),
            ExpressionNormalizer::Year => {
                let trimmed = raw.trim();
                if trimmed.len() >= 4 && trimmed.as_bytes()[..4].iter().all(|b| b.is_ascii_digit()) {
                    trimmed[..4].to_string()
                } else {
                    trimmed.to_string()
                }
            }
        }
    }
}

/// Functional / expression index mapping normalized string keys to row IDs.
///
/// Supports either a built-in [`ExpressionNormalizer`] (`Lower`, `Trim`, `Year`)
/// or an arbitrary caller-supplied normalization closure.
pub struct ExpressionIndex {
    name: String,
    expression: String,
    normalizer: Box<dyn Fn(&str) -> String + Send + Sync>,
    entries: HashMap<String, Vec<u64>>,
    total_entries: usize,
}

impl fmt::Debug for ExpressionIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExpressionIndex")
            .field("name", &self.name)
            .field("expression", &self.expression)
            .field("key_count", &self.entries.len())
            .field("total_entries", &self.total_entries)
            .finish()
    }
}

impl ExpressionIndex {
    /// Create an expression index using a caller-supplied normalization closure.
    pub fn new<F>(name: impl Into<String>, expression: impl Into<String>, normalizer: F) -> Self
    where
        F: Fn(&str) -> String + Send + Sync + 'static,
    {
        Self {
            name: name.into(),
            expression: expression.into(),
            normalizer: Box::new(normalizer),
            entries: HashMap::new(),
            total_entries: 0,
        }
    }

    /// Create an expression index using a built-in [`ExpressionNormalizer`].
    pub fn with_normalizer(
        name: impl Into<String>,
        expression: impl Into<String>,
        normalizer: ExpressionNormalizer,
    ) -> Self {
        Self::new(name, expression, move |raw| normalizer.apply(raw))
    }

    /// Index name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Expression description (e.g. `LOWER(email)`).
    pub fn expression(&self) -> &str {
        &self.expression
    }

    /// Insert a raw value mapped to `row_id`. Duplicate `(normalized_key, row_id)` pairs are ignored.
    pub fn insert(&mut self, raw_value: &str, row_id: u64) {
        let key = (self.normalizer)(raw_value);
        let ids = self.entries.entry(key).or_default();
        if !ids.contains(&row_id) {
            ids.push(row_id);
            self.total_entries += 1;
        }
    }

    /// Look up all row IDs matching the normalized form of `raw_value`.
    pub fn lookup(&self, raw_value: &str) -> Vec<u64> {
        let key = (self.normalizer)(raw_value);
        self.entries.get(&key).cloned().unwrap_or_default()
    }

    /// Remove `row_id` from the bucket for the normalized form of `raw_value`.
    /// Returns `true` if the entry existed and was removed.
    pub fn remove(&mut self, raw_value: &str, row_id: u64) -> bool {
        let key = (self.normalizer)(raw_value);
        if let Some(ids) = self.entries.get_mut(&key) {
            let before = ids.len();
            ids.retain(|&id| id != row_id);
            let removed = ids.len() < before;
            if removed {
                self.total_entries -= 1;
            }
            if ids.is_empty() {
                self.entries.remove(&key);
            }
            return removed;
        }
        false
    }

    /// Total number of indexed `(key, row_id)` entries.
    pub fn len(&self) -> usize {
        self.total_entries
    }

    /// Returns `true` if the index contains no entries.
    pub fn is_empty(&self) -> bool {
        self.total_entries == 0
    }

    /// Number of distinct normalized keys stored.
    pub fn key_count(&self) -> usize {
        self.entries.len()
    }
}

/// B-tree-ordered covering index that stores included column projections alongside row IDs,
/// allowing point and range queries to satisfy projections without touching heap storage.
#[derive(Debug, Clone)]
pub struct CoveringIndex {
    name: String,
    key_column: String,
    included_columns: Vec<String>,
    entries: BTreeMap<String, Vec<(u64, HashMap<String, Value>)>>,
    total_entries: usize,
}

impl CoveringIndex {
    /// Create a new covering index on `key_column` that retains `included_columns`.
    pub fn new(
        name: impl Into<String>,
        key_column: impl Into<String>,
        included_columns: Vec<String>,
    ) -> Self {
        Self {
            name: name.into(),
            key_column: key_column.into(),
            included_columns,
            entries: BTreeMap::new(),
            total_entries: 0,
        }
    }

    /// Index name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Indexed key column name.
    pub fn key_column(&self) -> &str {
        &self.key_column
    }

    /// Included (covered) column names.
    pub fn included_columns(&self) -> &[String] {
        &self.included_columns
    }

    /// Insert or update a covering index entry. Only columns listed in `included_columns` are stored.
    pub fn insert(&mut self, key: impl Into<String>, row_id: u64, mut values: HashMap<String, Value>) {
        let projected: HashMap<String, Value> = self
            .included_columns
            .iter()
            .filter_map(|col| values.remove(col).map(|v| (col.clone(), v)))
            .collect();

        let bucket = self.entries.entry(key.into()).or_default();
        if let Some(existing) = bucket.iter_mut().find(|(id, _)| *id == row_id) {
            existing.1 = projected;
        } else {
            bucket.push((row_id, projected));
            self.total_entries += 1;
        }
    }

    /// Remove a covering index entry for `(key, row_id)`. Returns `true` if removed.
    pub fn remove(&mut self, key: &str, row_id: u64) -> bool {
        if let Some(bucket) = self.entries.get_mut(key) {
            let before = bucket.len();
            bucket.retain(|(id, _)| *id != row_id);
            let removed = bucket.len() < before;
            if removed {
                self.total_entries -= 1;
            }
            if bucket.is_empty() {
                self.entries.remove(key);
            }
            return removed;
        }
        false
    }

    /// Index-only point lookup returning `(row_id, included_columns)` entries for `key`.
    pub fn lookup_covering(&self, key: &str) -> Vec<(u64, HashMap<String, Value>)> {
        self.entries.get(key).cloned().unwrap_or_default()
    }

    /// Index-only inclusive range lookup over `[start, end]` in sorted key order.
    pub fn range_covering(
        &self,
        start: &str,
        end: &str,
    ) -> Vec<(String, u64, HashMap<String, Value>)> {
        if start > end {
            return Vec::new();
        }
        let mut results = Vec::new();
        for (key, bucket) in self
            .entries
            .range::<str, _>((Bound::Included(start), Bound::Included(end)))
        {
            for (row_id, values) in bucket {
                results.push((key.clone(), *row_id, values.clone()));
            }
        }
        results
    }

    /// Total number of indexed `(key, row_id)` entries.
    pub fn len(&self) -> usize {
        self.total_entries
    }

    /// Returns `true` if the index contains no entries.
    pub fn is_empty(&self) -> bool {
        self.total_entries == 0
    }
}

/// Axis-aligned 2D bounding box for spatial indexing.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BoundingBox {
    pub min_x: f64,
    pub min_y: f64,
    pub max_x: f64,
    pub max_y: f64,
}

impl BoundingBox {
    /// Create a new axis-aligned bounding box.
    pub fn new(min_x: f64, min_y: f64, max_x: f64, max_y: f64) -> Self {
        Self {
            min_x,
            min_y,
            max_x,
            max_y,
        }
    }

    /// Returns `true` if `(x, y)` lies inside or on the boundary of this box.
    pub fn contains(&self, x: f64, y: f64) -> bool {
        x >= self.min_x && x <= self.max_x && y >= self.min_y && y <= self.max_y
    }

    /// Returns `true` if this bounding box overlaps or touches `other`.
    pub fn intersects(&self, other: &BoundingBox) -> bool {
        !(other.min_x > self.max_x
            || other.max_x < self.min_x
            || other.min_y > self.max_y
            || other.max_y < self.min_y)
    }

    /// Split this bounding box into 4 quadrants: `[NW, NE, SW, SE]`.
    fn subdivide(&self) -> [BoundingBox; 4] {
        let mid_x = self.min_x + (self.max_x - self.min_x) * 0.5;
        let mid_y = self.min_y + (self.max_y - self.min_y) * 0.5;
        [
            BoundingBox::new(self.min_x, mid_y, mid_x, self.max_y),
            BoundingBox::new(mid_x, mid_y, self.max_x, self.max_y),
            BoundingBox::new(self.min_x, self.min_y, mid_x, mid_y),
            BoundingBox::new(mid_x, self.min_y, self.max_x, mid_y),
        ]
    }
}

/// A 2D spatial point associated with a row/entity ID.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuadPoint {
    pub id: u64,
    pub x: f64,
    pub y: f64,
}

/// 2D recursive spatial quadtree with automatic 4-quadrant subdivision up to [`MAX_QUADTREE_DEPTH`].
#[derive(Debug, Clone)]
pub struct QuadTree {
    bounds: BoundingBox,
    capacity: usize,
    depth: usize,
    points: Vec<QuadPoint>,
    children: Option<Box<[QuadTree; 4]>>,
    count: usize,
}

impl QuadTree {
    /// Maximum subdivision depth (`12`).
    pub const MAX_DEPTH: usize = MAX_QUADTREE_DEPTH;

    /// Create a new root quadtree covering `bounds` with leaf node `capacity` (clamped to >= 1).
    pub fn new(bounds: BoundingBox, capacity: usize) -> Self {
        Self::with_depth(bounds, capacity.max(1), 0)
    }

    fn with_depth(bounds: BoundingBox, capacity: usize, depth: usize) -> Self {
        Self {
            bounds,
            capacity,
            depth,
            points: Vec::new(),
            children: None,
            count: 0,
        }
    }

    /// Bounding box covered by this quadtree node.
    pub fn bounds(&self) -> BoundingBox {
        self.bounds
    }

    /// Insert a point into the quadtree. Returns `false` if the point lies outside `bounds`.
    pub fn insert(&mut self, point: QuadPoint) -> bool {
        if !self.bounds.contains(point.x, point.y) {
            return false;
        }

        if self.children.is_none() {
            if self.points.len() < self.capacity || self.depth >= Self::MAX_DEPTH {
                self.points.push(point);
                self.count += 1;
                return true;
            }
            self.subdivide();
        }

        if let Some(children) = self.children.as_mut() {
            for child in children.iter_mut() {
                if child.insert(point.clone()) {
                    self.count += 1;
                    return true;
                }
            }
        }

        false
    }

    fn subdivide(&mut self) {
        let quadrants = self.bounds.subdivide();
        let next_depth = self.depth + 1;
        let mut children = Box::new([
            QuadTree::with_depth(quadrants[0], self.capacity, next_depth),
            QuadTree::with_depth(quadrants[1], self.capacity, next_depth),
            QuadTree::with_depth(quadrants[2], self.capacity, next_depth),
            QuadTree::with_depth(quadrants[3], self.capacity, next_depth),
        ]);

        let existing = std::mem::take(&mut self.points);
        for pt in existing {
            let mut placed = false;
            for child in children.iter_mut() {
                if child.insert(pt.clone()) {
                    placed = true;
                    break;
                }
            }
            if !placed {
                self.points.push(pt);
            }
        }

        self.children = Some(children);
    }

    /// Return all points contained within the inclusive bounding box `range`.
    pub fn query_range(&self, range: &BoundingBox) -> Vec<QuadPoint> {
        let mut found = Vec::new();
        self.query_range_into(range, &mut found);
        found
    }

    fn query_range_into(&self, range: &BoundingBox, out: &mut Vec<QuadPoint>) {
        if !self.bounds.intersects(range) {
            return;
        }

        for point in &self.points {
            if range.contains(point.x, point.y) {
                out.push(point.clone());
            }
        }

        if let Some(children) = self.children.as_ref() {
            for child in children.iter() {
                child.query_range_into(range, out);
            }
        }
    }

    /// Total number of points stored in this quadtree.
    pub fn len(&self) -> usize {
        self.count
    }

    /// Returns `true` if no points are stored in this quadtree.
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Maximum depth currently reached in this subtree (0 if un-subdivided).
    pub fn max_depth_used(&self) -> usize {
        match &self.children {
            None => self.depth,
            Some(children) => children
                .iter()
                .map(|c| c.max_depth_used())
                .max()
                .unwrap_or(self.depth),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_expression_index_case_insensitive_and_removal() {
        let mut idx = ExpressionIndex::with_normalizer(
            "idx_users_email_lower",
            "LOWER(email)",
            ExpressionNormalizer::Lower,
        );
        assert!(idx.is_empty());

        idx.insert("Alice@Example.COM", 1);
        idx.insert("alice@example.com", 2);
        idx.insert("Bob@Example.com", 3);
        // Duplicate (normalized_key, row_id) should be ignored.
        idx.insert("ALICE@EXAMPLE.COM", 1);

        assert_eq!(idx.len(), 3);
        assert_eq!(idx.key_count(), 2);

        let mut alice_rows = idx.lookup("aLiCe@eXaMpLe.CoM");
        alice_rows.sort();
        assert_eq!(alice_rows, vec![1, 2]);
        assert_eq!(idx.lookup("bob@example.com"), vec![3]);
        assert!(idx.lookup("missing@example.com").is_empty());

        assert!(idx.remove("ALICE@example.com", 1));
        assert!(!idx.remove("ALICE@example.com", 1));
        assert_eq!(idx.lookup("alice@example.com"), vec![2]);
        assert_eq!(idx.len(), 2);

        assert!(idx.remove("alice@example.com", 2));
        assert!(idx.lookup("alice@example.com").is_empty());
        assert_eq!(idx.key_count(), 1);
        assert_eq!(idx.len(), 1);
    }

    #[test]
    fn test_expression_index_trim_year_and_custom_closure() {
        let mut trim_idx = ExpressionIndex::with_normalizer(
            "idx_code_trim",
            "TRIM(code)",
            ExpressionNormalizer::Trim,
        );
        trim_idx.insert("  ABC-123  ", 10);
        assert_eq!(trim_idx.lookup("ABC-123"), vec![10]);

        let mut year_idx = ExpressionIndex::with_normalizer(
            "idx_created_year",
            "YEAR(created_at)",
            ExpressionNormalizer::Year,
        );
        year_idx.insert("2026-11-16T12:00:00Z", 1);
        year_idx.insert(" 2026/01/05", 2);
        year_idx.insert("2025-12-31", 3);
        let mut y2026 = year_idx.lookup("2026");
        y2026.sort();
        assert_eq!(y2026, vec![1, 2]);
        assert_eq!(year_idx.lookup("2025-06-01"), vec![3]);

        let mut domain_idx = ExpressionIndex::new("idx_domain", "DOMAIN(email)", |s| {
            s.rsplit('@').next().unwrap_or(s).trim().to_lowercase()
        });
        domain_idx.insert("user1@Acme.Org", 7);
        domain_idx.insert("user2@acme.org", 8);
        let mut acme = domain_idx.lookup("other@ACME.ORG");
        acme.sort();
        assert_eq!(acme, vec![7, 8]);
    }

    #[test]
    fn test_covering_index_point_and_range_lookup() {
        let mut idx = CoveringIndex::new(
            "idx_users_email_cov",
            "email",
            vec!["name".to_string(), "status".to_string()],
        );
        assert!(idx.is_empty());

        let make_row = |name: &str, status: &str, secret: &str| {
            let mut m = HashMap::new();
            m.insert("name".to_string(), json!(name));
            m.insert("status".to_string(), json!(status));
            m.insert("secret".to_string(), json!(secret)); // Not included
            m
        };

        idx.insert("charlie@ex.com", 3, make_row("Charlie", "active", "s3"));
        idx.insert("alice@ex.com", 1, make_row("Alice", "active", "s1"));
        idx.insert("bob@ex.com", 2, make_row("Bob", "inactive", "s2"));
        idx.insert("alice@ex.com", 4, make_row("Alice2", "pending", "s4"));
        assert_eq!(idx.len(), 4);

        // Update existing (key, row_id) keeps len unchanged.
        idx.insert("bob@ex.com", 2, make_row("Bob Updated", "active", "s2b"));
        assert_eq!(idx.len(), 4);

        // Point lookup returns only included columns.
        let bob = idx.lookup_covering("bob@ex.com");
        assert_eq!(bob.len(), 1);
        assert_eq!(bob[0].0, 2);
        assert_eq!(bob[0].1.get("name"), Some(&json!("Bob Updated")));
        assert_eq!(bob[0].1.get("status"), Some(&json!("active")));
        assert!(!bob[0].1.contains_key("secret"));

        assert!(idx.lookup_covering("nobody@ex.com").is_empty());

        // Range lookup returns results in B-tree key order, inclusive on both ends.
        let range = idx.range_covering("alice@ex.com", "bob@ex.com");
        assert_eq!(range.len(), 3);
        assert_eq!(range[0].0, "alice@ex.com");
        assert_eq!(range[0].1, 1);
        assert_eq!(range[1].0, "alice@ex.com");
        assert_eq!(range[1].1, 4);
        assert_eq!(range[2].0, "bob@ex.com");
        assert_eq!(range[2].1, 2);

        // Inverted range returns empty.
        assert!(idx.range_covering("z@ex.com", "a@ex.com").is_empty());

        // Remove cleans up empty bucket.
        assert!(idx.remove("bob@ex.com", 2));
        assert!(!idx.remove("bob@ex.com", 2));
        assert!(idx.lookup_covering("bob@ex.com").is_empty());
        assert_eq!(idx.len(), 3);
    }

    #[test]
    fn test_quadtree_subdivision_and_bruteforce_cross_check() {
        let world = BoundingBox::new(0.0, 0.0, 100.0, 100.0);
        let mut tree = QuadTree::new(world, 4);
        let mut all_points = Vec::new();

        // Insert 225 points on a grid including exact midpoint boundaries and corners.
        let mut id = 0u64;
        for xi in 0..15 {
            for yi in 0..15 {
                let x = (xi as f64) * 100.0 / 14.0;
                let y = (yi as f64) * 100.0 / 14.0;
                let pt = QuadPoint { id, x, y };
                assert!(tree.insert(pt.clone()));
                all_points.push(pt);
                id += 1;
            }
        }
        // Out-of-bounds point must be rejected.
        assert!(!tree.insert(QuadPoint {
            id: 9999,
            x: 100.1,
            y: 50.0
        }));
        assert!(!tree.insert(QuadPoint {
            id: 10000,
            x: -1.0,
            y: 10.0
        }));

        assert_eq!(tree.len(), 225);
        assert!(tree.max_depth_used() >= 3);
        assert!(tree.max_depth_used() <= MAX_QUADTREE_DEPTH);

        let queries = vec![
            BoundingBox::new(0.0, 0.0, 100.0, 100.0),
            BoundingBox::new(0.0, 0.0, 0.0, 0.0),
            BoundingBox::new(25.0, 25.0, 75.0, 75.0),
            BoundingBox::new(50.0, 0.0, 50.0, 100.0),
            BoundingBox::new(10.0, 60.0, 40.0, 95.0),
            BoundingBox::new(80.0, 80.0, 120.0, 120.0),
            BoundingBox::new(110.0, 110.0, 150.0, 150.0),
            BoundingBox::new(49.0, 49.0, 51.0, 51.0),
        ];

        for q in queries {
            let mut got = tree.query_range(&q);
            got.sort_by_key(|p| p.id);

            let mut expected: Vec<QuadPoint> = all_points
                .iter()
                .filter(|p| q.contains(p.x, p.y))
                .cloned()
                .collect();
            expected.sort_by_key(|p| p.id);

            assert_eq!(got, expected, "mismatch for query {:?}", q);
        }
    }

    #[test]
    fn test_quadtree_respects_max_depth_with_coincident_points() {
        let world = BoundingBox::new(0.0, 0.0, 100.0, 100.0);
        let mut tree = QuadTree::new(world, 2);

        for id in 0..20u64 {
            assert!(tree.insert(QuadPoint {
                id,
                x: 42.0,
                y: 42.0,
            }));
        }

        assert_eq!(tree.len(), 20);
        assert_eq!(tree.max_depth_used(), MAX_QUADTREE_DEPTH);

        let mut got = tree.query_range(&BoundingBox::new(42.0, 42.0, 42.0, 42.0));
        got.sort_by_key(|p| p.id);
        assert_eq!(got.len(), 20);
        assert_eq!(got[0].id, 0);
        assert_eq!(got[19].id, 19);
    }
}
