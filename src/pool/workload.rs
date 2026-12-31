//! Workload classification, priority queueing, and memory budget tracking.

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;

/// Default memory budgets (in bytes) recommended per workload class.
pub const DEFAULT_OLTP_MEMORY_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_OLTP_MAX_MEMORY_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_OLAP_MEMORY_BYTES: usize = 128 * 1024 * 1024;
pub const DEFAULT_OLAP_MAX_MEMORY_BYTES: usize = 512 * 1024 * 1024;

/// Execution priority for queued queries.
///
/// Ordered from lowest to highest (`Low < Normal < High < Critical`) so that
/// [`BinaryHeap`] pops the highest-priority query first.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum QueryPriority {
    Low,
    #[default]
    Normal,
    High,
    Critical,
}

impl QueryPriority {
    /// Numeric priority rank (higher is more urgent).
    pub fn rank(self) -> u8 {
        match self {
            Self::Low => 0,
            Self::Normal => 1,
            Self::High => 2,
            Self::Critical => 3,
        }
    }
}

/// High-level workload classification for incoming SQL statements.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum WorkloadClass {
    /// Latency-sensitive point lookups and keyed DML.
    Oltp,
    /// Throughput/memory-intensive analytical queries.
    Olap,
}

impl WorkloadClass {
    /// Recommended scheduling priority for this workload class.
    pub fn recommended_priority(self) -> QueryPriority {
        match self {
            Self::Oltp => QueryPriority::High,
            Self::Olap => QueryPriority::Low,
        }
    }

    /// Recommended per-query memory budget for this workload class.
    pub fn recommended_memory_budget(self) -> MemoryBudget {
        match self {
            Self::Oltp => MemoryBudget {
                recommended_bytes: DEFAULT_OLTP_MEMORY_BYTES,
                max_bytes: DEFAULT_OLTP_MAX_MEMORY_BYTES,
            },
            Self::Olap => MemoryBudget {
                recommended_bytes: DEFAULT_OLAP_MEMORY_BYTES,
                max_bytes: DEFAULT_OLAP_MAX_MEMORY_BYTES,
            },
        }
    }
}

/// Recommended and maximum memory budget for a query workload.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryBudget {
    pub recommended_bytes: usize,
    pub max_bytes: usize,
}

/// Combined workload classification and resource recommendations.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkloadClassification {
    pub class: WorkloadClass,
    pub priority: QueryPriority,
    pub memory_budget: MemoryBudget,
}

/// Lightweight heuristic classifier separating OLTP and OLAP SQL queries.
pub struct WorkloadClassifier;

impl WorkloadClassifier {
    /// Classify a SQL statement as [`WorkloadClass::Oltp`] or [`WorkloadClass::Olap`].
    ///
    /// Point lookups and keyed DML statements are classified as `Oltp`. Queries
    /// containing `GROUP BY`, `GROUPING SETS`, `CUBE`, `ROLLUP`, `HAVING`,
    /// multi-`JOIN`s (2 or more), window functions (`OVER (...)` / `PARTITION BY`),
    /// or aggregate functions in `SELECT`/`WITH` queries are classified as `Olap`.
    pub fn classify(sql: &str) -> WorkloadClass {
        let tokens = tokenize_sql(sql);
        if tokens.is_empty() {
            return WorkloadClass::Oltp;
        }

        if has_structural_olap(&tokens) {
            return WorkloadClass::Olap;
        }

        let is_dml = matches!(
            tokens[0].as_str(),
            "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "REPLACE"
        );
        if !is_dml && has_aggregate_call(&tokens) {
            return WorkloadClass::Olap;
        }

        WorkloadClass::Oltp
    }

    /// Classify a SQL statement and return recommended priority and memory budget.
    pub fn classify_with_recommendation(sql: &str) -> WorkloadClassification {
        let class = Self::classify(sql);
        WorkloadClassification {
            class,
            priority: class.recommended_priority(),
            memory_budget: class.recommended_memory_budget(),
        }
    }
}

const AGGREGATE_FUNCTIONS: &[&str] = &[
    "COUNT",
    "SUM",
    "AVG",
    "MIN",
    "MAX",
    "STDDEV",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "VARIANCE",
    "VAR_POP",
    "VAR_SAMP",
    "ARRAY_AGG",
    "STRING_AGG",
    "GROUP_CONCAT",
    "PERCENTILE_CONT",
    "PERCENTILE_DISC",
    "MEDIAN",
    "APPROX_COUNT_DISTINCT",
];

fn has_structural_olap(tokens: &[String]) -> bool {
    let mut join_count = 0usize;

    for i in 0..tokens.len() {
        let tok = tokens[i].as_str();
        let next = tokens.get(i + 1).map(String::as_str);

        match tok {
            "GROUP" if next == Some("BY") => return true,
            "GROUPING" if next == Some("SETS") => return true,
            "PARTITION" if next == Some("BY") => return true,
            "WITH" if next == Some("ROLLUP") => return true,
            "CUBE" if next == Some("(") => return true,
            "ROLLUP" if next == Some("(") => return true,
            "OVER" if next == Some("(") => return true,
            "HAVING" => return true,
            "JOIN" => {
                join_count += 1;
                if join_count >= 2 {
                    return true;
                }
            }
            _ => {}
        }
    }

    false
}

fn has_aggregate_call(tokens: &[String]) -> bool {
    for i in 0..tokens.len() {
        let tok = tokens[i].as_str();
        let next = tokens.get(i + 1).map(String::as_str);
        if next == Some("(") && AGGREGATE_FUNCTIONS.contains(&tok) {
            return true;
        }
    }
    false
}

/// Strip comments and string literals, uppercase identifiers/keywords, and emit
/// word and parenthesis tokens for robust boundary-aware matching.
fn tokenize_sql(sql: &str) -> Vec<String> {
    let mut chars = sql.chars().peekable();
    let mut tokens = Vec::new();
    let mut current = String::new();

    let flush_word = |buf: &mut String, out: &mut Vec<String>| {
        if !buf.is_empty() {
            out.push(std::mem::take(buf));
        }
    };

    while let Some(ch) = chars.next() {
        match ch {
            // Line comment: -- ... \n
            '-' if chars.peek() == Some(&'-') => {
                flush_word(&mut current, &mut tokens);
                chars.next();
                for c in chars.by_ref() {
                    if c == '\n' {
                        break;
                    }
                }
            }
            // Block comment: /* ... */
            '/' if chars.peek() == Some(&'*') => {
                flush_word(&mut current, &mut tokens);
                chars.next();
                while let Some(c) = chars.next() {
                    if c == '*' && chars.peek() == Some(&'/') {
                        chars.next();
                        break;
                    }
                }
            }
            // Single-quoted string literal: '...' with '' escape
            '\'' => {
                flush_word(&mut current, &mut tokens);
                while let Some(c) = chars.next() {
                    if c == '\'' {
                        if chars.peek() == Some(&'\'') {
                            chars.next();
                        } else {
                            break;
                        }
                    }
                }
            }
            '(' => {
                flush_word(&mut current, &mut tokens);
                tokens.push("(".to_string());
            }
            ')' => {
                flush_word(&mut current, &mut tokens);
                tokens.push(")".to_string());
            }
            c if c.is_ascii_alphanumeric() || c == '_' => {
                current.push(c.to_ascii_uppercase());
            }
            _ => {
                flush_word(&mut current, &mut tokens);
            }
        }
    }

    flush_word(&mut current, &mut tokens);
    tokens
}

/// A query waiting in [`PriorityQueryQueue`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedQuery {
    pub id: String,
    pub sql: String,
    pub priority: QueryPriority,
    pub workload: WorkloadClass,
    pub enqueued_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HeapEntry(QueuedQuery);

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .priority
            .cmp(&other.0.priority)
            .then_with(|| other.0.enqueued_seq.cmp(&self.0.enqueued_seq))
            .then_with(|| other.0.id.cmp(&self.0.id))
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Priority queue for queries ordered by highest [`QueryPriority`] first, with
/// FIFO tie-breaking by `enqueued_seq`.
#[derive(Clone, Debug, Default)]
pub struct PriorityQueryQueue {
    heap: BinaryHeap<HeapEntry>,
    next_seq: u64,
}

impl PriorityQueryQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Push a pre-built [`QueuedQuery`], preserving its `enqueued_seq`.
    pub fn push(&mut self, query: QueuedQuery) {
        self.next_seq = self.next_seq.max(query.enqueued_seq.saturating_add(1));
        self.heap.push(HeapEntry(query));
    }

    /// Enqueue a query with an automatically assigned monotonic sequence number.
    pub fn enqueue(
        &mut self,
        id: impl Into<String>,
        sql: impl Into<String>,
        priority: QueryPriority,
        workload: WorkloadClass,
    ) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        self.heap.push(HeapEntry(QueuedQuery {
            id: id.into(),
            sql: sql.into(),
            priority,
            workload,
            enqueued_seq: seq,
        }));
        seq
    }

    /// Classify `sql` and enqueue it with the recommended priority and workload class.
    pub fn enqueue_classified(
        &mut self,
        id: impl Into<String>,
        sql: impl Into<String>,
    ) -> WorkloadClassification {
        let sql_str = sql.into();
        let rec = WorkloadClassifier::classify_with_recommendation(&sql_str);
        self.enqueue(id, sql_str, rec.priority, rec.class);
        rec
    }

    /// Pop the highest-priority query (FIFO within equal priority).
    pub fn pop(&mut self) -> Option<QueuedQuery> {
        self.heap.pop().map(|entry| entry.0)
    }

    /// Peek at the next query to be popped without removing it.
    pub fn peek(&self) -> Option<&QueuedQuery> {
        self.heap.peek().map(|entry| &entry.0)
    }

    /// Number of queued queries.
    pub fn len(&self) -> usize {
        self.heap.len()
    }

    /// Returns `true` if no queries are queued.
    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }
}

#[derive(Debug)]
struct MemoryBudgetInner {
    global_limit: usize,
    per_query_limit: usize,
    used: AtomicUsize,
}

/// Lock-free atomic tracker enforcing global and per-query memory budgets.
#[derive(Clone, Debug)]
pub struct MemoryBudgetTracker {
    inner: Arc<MemoryBudgetInner>,
}

impl Default for MemoryBudgetTracker {
    fn default() -> Self {
        Self::new(1024 * 1024 * 1024, 256 * 1024 * 1024)
    }
}

impl MemoryBudgetTracker {
    /// Create a tracker with the given global budget and per-query cap (in bytes).
    pub fn new(global_limit: usize, per_query_limit: usize) -> Self {
        Self {
            inner: Arc::new(MemoryBudgetInner {
                global_limit,
                per_query_limit,
                used: AtomicUsize::new(0),
            }),
        }
    }

    /// Attempt to reserve `bytes` for `query_id`.
    ///
    /// Returns an RAII [`MemoryReservation`] that releases the reserved bytes
    /// automatically when dropped.
    pub fn try_reserve(
        &self,
        query_id: impl Into<String>,
        bytes: usize,
    ) -> Result<MemoryReservation, String> {
        let query_id = query_id.into();
        if bytes > self.inner.per_query_limit {
            return Err(format!(
                "Query '{}' requested {} bytes, exceeding per-query limit of {} bytes",
                query_id, bytes, self.inner.per_query_limit
            ));
        }

        let mut current = self.inner.used.load(AtomicOrdering::Acquire);
        loop {
            let next = match current.checked_add(bytes) {
                Some(sum) if sum <= self.inner.global_limit => sum,
                _ => {
                    let available = self.inner.global_limit.saturating_sub(current);
                    return Err(format!(
                        "Query '{}' requested {} bytes, but only {} of {} global budget bytes are available",
                        query_id, bytes, available, self.inner.global_limit
                    ));
                }
            };

            match self.inner.used.compare_exchange_weak(
                current,
                next,
                AtomicOrdering::AcqRel,
                AtomicOrdering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(MemoryReservation {
                        query_id,
                        bytes,
                        inner: Arc::clone(&self.inner),
                        released: false,
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }

    /// Currently reserved bytes across all active queries.
    pub fn used_bytes(&self) -> usize {
        self.inner.used.load(AtomicOrdering::Acquire)
    }

    /// Remaining reservable bytes within the global budget.
    pub fn available_bytes(&self) -> usize {
        self.inner.global_limit.saturating_sub(self.used_bytes())
    }

    /// Configured global memory limit in bytes.
    pub fn global_limit(&self) -> usize {
        self.inner.global_limit
    }

    /// Configured per-query memory cap in bytes.
    pub fn per_query_limit(&self) -> usize {
        self.inner.per_query_limit
    }
}

/// RAII guard representing an active memory reservation.
///
/// Reserved bytes are returned to the owning [`MemoryBudgetTracker`] when this
/// reservation is dropped (or explicitly released).
#[derive(Debug)]
pub struct MemoryReservation {
    query_id: String,
    bytes: usize,
    inner: Arc<MemoryBudgetInner>,
    released: bool,
}

impl MemoryReservation {
    /// Query identifier associated with this reservation.
    pub fn query_id(&self) -> &str {
        &self.query_id
    }

    /// Number of bytes held by this reservation.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Explicitly release the reserved bytes before scope exit.
    pub fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        if !self.released && self.bytes > 0 {
            self.released = true;
            self.inner.used.fetch_sub(self.bytes, AtomicOrdering::AcqRel);
        }
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.release_inner();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_priority_ordering() {
        assert!(QueryPriority::Critical > QueryPriority::High);
        assert!(QueryPriority::High > QueryPriority::Normal);
        assert!(QueryPriority::Normal > QueryPriority::Low);
        assert!(QueryPriority::Critical.rank() > QueryPriority::Low.rank());
    }

    #[test]
    fn test_priority_queue_ordering_and_fifo_tie_breaking() {
        let mut queue = PriorityQueryQueue::new();
        assert!(queue.is_empty());
        assert_eq!(queue.len(), 0);
        assert!(queue.pop().is_none());

        queue.push(QueuedQuery {
            id: "low-1".into(),
            sql: "SELECT COUNT(*) FROM events".into(),
            priority: QueryPriority::Low,
            workload: WorkloadClass::Olap,
            enqueued_seq: 1,
        });
        queue.push(QueuedQuery {
            id: "high-2".into(),
            sql: "SELECT * FROM users WHERE id = 2".into(),
            priority: QueryPriority::High,
            workload: WorkloadClass::Oltp,
            enqueued_seq: 20,
        });
        queue.push(QueuedQuery {
            id: "high-1".into(),
            sql: "SELECT * FROM users WHERE id = 1".into(),
            priority: QueryPriority::High,
            workload: WorkloadClass::Oltp,
            enqueued_seq: 10,
        });
        queue.push(QueuedQuery {
            id: "crit-1".into(),
            sql: "DELETE FROM sessions WHERE id = 9".into(),
            priority: QueryPriority::Critical,
            workload: WorkloadClass::Oltp,
            enqueued_seq: 30,
        });
        queue.push(QueuedQuery {
            id: "norm-1".into(),
            sql: "SELECT name FROM users WHERE id = 3".into(),
            priority: QueryPriority::Normal,
            workload: WorkloadClass::Oltp,
            enqueued_seq: 5,
        });
        queue.push(QueuedQuery {
            id: "high-3".into(),
            sql: "SELECT * FROM users WHERE id = 4".into(),
            priority: QueryPriority::High,
            workload: WorkloadClass::Oltp,
            enqueued_seq: 25,
        });

        assert_eq!(queue.len(), 6);
        assert!(!queue.is_empty());

        let popped: Vec<String> = std::iter::from_fn(|| queue.pop().map(|q| q.id)).collect();
        assert_eq!(
            popped,
            vec!["crit-1", "high-1", "high-2", "high-3", "norm-1", "low-1"]
        );
        assert!(queue.is_empty());
    }

    #[test]
    fn test_priority_queue_enqueue_assigns_fifo_sequence() {
        let mut queue = PriorityQueryQueue::new();
        let s1 = queue.enqueue("a", "SELECT 1", QueryPriority::Normal, WorkloadClass::Oltp);
        let s2 = queue.enqueue("b", "SELECT 2", QueryPriority::Normal, WorkloadClass::Oltp);
        let s3 = queue.enqueue("c", "SELECT 3", QueryPriority::Normal, WorkloadClass::Oltp);
        assert!(s1 < s2 && s2 < s3);

        assert_eq!(queue.pop().unwrap().id, "a");
        assert_eq!(queue.pop().unwrap().id, "b");
        assert_eq!(queue.pop().unwrap().id, "c");
    }

    #[test]
    fn test_workload_classifier_oltp() {
        let oltp_queries = [
            "SELECT * FROM users WHERE id = 42",
            "SELECT email FROM users WHERE user_id = 'abc'",
            "INSERT INTO orders (id, total) VALUES (1, 19.99)",
            "UPDATE users SET name = 'Ada' WHERE id = 7",
            "DELETE FROM sessions WHERE session_id = 'xyz'",
            "SELECT u.name, p.bio FROM users u JOIN profiles p ON u.id = p.user_id WHERE u.id = 1",
            // Keywords inside comments or string literals should not trigger OLAP
            "SELECT * FROM events WHERE note = 'GROUP BY ROLLUP CUBE'",
            "/* GROUP BY SUM(x) */ SELECT * FROM account_totals WHERE id = 3",
            "SELECT * FROM users -- OVER (PARTITION BY org_id)\nWHERE id = 5",
        ];

        for sql in oltp_queries {
            assert_eq!(
                WorkloadClassifier::classify(sql),
                WorkloadClass::Oltp,
                "expected OLTP for: {sql}"
            );
            let rec = WorkloadClassifier::classify_with_recommendation(sql);
            assert_eq!(rec.class, WorkloadClass::Oltp);
            assert_eq!(rec.priority, QueryPriority::High);
            assert_eq!(rec.memory_budget.recommended_bytes, DEFAULT_OLTP_MEMORY_BYTES);
        }
    }

    #[test]
    fn test_workload_classifier_olap() {
        let olap_queries = [
            "SELECT dept, COUNT(*) FROM employees GROUP BY dept",
            "select region, product, sum(sales) from sales group by cube(region, product)",
            "SELECT year, quarter, SUM(rev) FROM revenue GROUP BY ROLLUP(year, quarter)",
            "SELECT a, b, SUM(c) FROM t GROUP BY GROUPING SETS ((a), (b))",
            "SELECT * FROM t WITH ROLLUP",
            "SELECT a.id FROM a JOIN b ON a.id = b.a_id JOIN c ON b.id = c.b_id",
            "SELECT id, SUM(amount) OVER (PARTITION BY user_id ORDER BY ts) FROM tx",
            "SELECT id, ROW_NUMBER() OVER(ORDER BY score DESC) FROM scores",
            "SELECT COUNT(*) FROM orders",
            "SELECT AVG(latency_ms), MAX(latency_ms) FROM requests",
            "SELECT SUM(amount) FROM orders WHERE region = 'EMEA'",
            "SELECT user_id FROM events HAVING COUNT (*) > 10",
        ];

        for sql in olap_queries {
            assert_eq!(
                WorkloadClassifier::classify(sql),
                WorkloadClass::Olap,
                "expected OLAP for: {sql}"
            );
            let rec = WorkloadClassifier::classify_with_recommendation(sql);
            assert_eq!(rec.class, WorkloadClass::Olap);
            assert_eq!(rec.priority, QueryPriority::Low);
            assert_eq!(rec.memory_budget.recommended_bytes, DEFAULT_OLAP_MEMORY_BYTES);
        }
    }

    #[test]
    fn test_enqueue_classified_uses_recommendation() {
        let mut queue = PriorityQueryQueue::new();
        let olap_rec = queue.enqueue_classified("olap-1", "SELECT dept, COUNT(*) FROM emp GROUP BY dept");
        let oltp_rec = queue.enqueue_classified("oltp-1", "SELECT * FROM emp WHERE id = 1");

        assert_eq!(olap_rec.class, WorkloadClass::Olap);
        assert_eq!(oltp_rec.class, WorkloadClass::Oltp);

        // OLTP query gets higher recommended priority than OLAP query.
        let first = queue.pop().unwrap();
        let second = queue.pop().unwrap();
        assert_eq!(first.id, "oltp-1");
        assert_eq!(second.id, "olap-1");
    }

    #[test]
    fn test_memory_budget_reservation_limits_and_raii_release() {
        let tracker = MemoryBudgetTracker::new(1000, 600);
        assert_eq!(tracker.used_bytes(), 0);
        assert_eq!(tracker.available_bytes(), 1000);
        assert_eq!(tracker.global_limit(), 1000);
        assert_eq!(tracker.per_query_limit(), 600);

        // Reject exceeding per-query limit without consuming budget.
        let err = tracker.try_reserve("q-too-big", 601).unwrap_err();
        assert!(err.contains("per-query limit"));
        assert_eq!(tracker.used_bytes(), 0);

        // Reserve within both limits.
        let r1 = tracker.try_reserve("q1", 600).unwrap();
        assert_eq!(r1.query_id(), "q1");
        assert_eq!(r1.bytes(), 600);
        assert_eq!(tracker.used_bytes(), 600);
        assert_eq!(tracker.available_bytes(), 400);

        // Reject exceeding global limit.
        let err = tracker.try_reserve("q2", 401).unwrap_err();
        assert!(err.contains("global budget"));
        assert_eq!(tracker.used_bytes(), 600);

        // Reserve remaining capacity in a nested scope and verify Drop releases it.
        {
            let r2 = tracker.try_reserve("q2", 400).unwrap();
            assert_eq!(tracker.used_bytes(), 1000);
            assert_eq!(tracker.available_bytes(), 0);
            assert!(tracker.try_reserve("q3", 1).is_err());
            drop(r2);
        }

        assert_eq!(tracker.used_bytes(), 600);
        assert_eq!(tracker.available_bytes(), 400);

        // Explicit release also frees bytes once without double-subtracting on drop.
        r1.release();
        assert_eq!(tracker.used_bytes(), 0);
        assert_eq!(tracker.available_bytes(), 1000);
    }

    #[test]
    fn test_memory_budget_zero_and_overflow_handling() {
        let tracker = MemoryBudgetTracker::new(usize::MAX, usize::MAX);
        let r1 = tracker.try_reserve("q1", usize::MAX - 10).unwrap();
        assert!(tracker.try_reserve("q2", 11).is_err());
        assert_eq!(tracker.available_bytes(), 10);

        let r0 = tracker.try_reserve("q-zero", 0).unwrap();
        assert_eq!(tracker.used_bytes(), usize::MAX - 10);
        drop(r0);
        assert_eq!(tracker.used_bytes(), usize::MAX - 10);

        drop(r1);
        assert_eq!(tracker.used_bytes(), 0);
    }
}
