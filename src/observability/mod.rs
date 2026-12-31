//! Observability Module - Metrics, Tracing, and Monitoring

pub mod metrics;
pub mod tracing;

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;

/// Metric types
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum MetricType {
    Counter,
    Gauge,
    Histogram,
}

/// A single metric
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Metric {
    pub name: String,
    pub metric_type: MetricType,
    pub value: f64,
    pub labels: HashMap<String, String>,
    pub timestamp: i64,
}

/// Query execution span for tracing
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Span {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub operation_name: String,
    pub start_time: i64,
    pub end_time: Option<i64>,
    pub status: SpanStatus,
    pub attributes: HashMap<String, String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum SpanStatus {
    Ok,
    Error(String),
    InProgress,
}

/// Slow query entry
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SlowQuery {
    pub query: String,
    pub execution_time_ms: u64,
    pub timestamp: i64,
    pub user_id: Option<String>,
}

/// Counter metric
pub struct Counter {
    value: AtomicU64,
    name: String,
}

impl Counter {
    pub fn new(name: &str) -> Self {
        Self {
            value: AtomicU64::new(0),
            name: name.to_string(),
        }
    }

    pub fn inc(&self) {
        self.value.fetch_add(1, Ordering::Relaxed);
    }

    pub fn add(&self, n: u64) {
        self.value.fetch_add(n, Ordering::Relaxed);
    }

    pub fn get(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }
}

/// Gauge metric
pub struct Gauge {
    value: AtomicU64,
    name: String,
}

impl Gauge {
    pub fn new(name: &str) -> Self {
        Self {
            value: AtomicU64::new(0),
            name: name.to_string(),
        }
    }

    pub fn set(&self, v: u64) {
        self.value.store(v, Ordering::Relaxed);
    }

    pub fn inc(&self) {
        self.value.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec(&self) {
        self.value.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn get(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }
}

/// Histogram for latency tracking
pub struct Histogram {
    buckets: Vec<AtomicU64>,
    bucket_bounds: Vec<f64>,
    sum: AtomicU64,
    count: AtomicU64,
    name: String,
}

impl Histogram {
    pub fn new(name: &str, bounds: Vec<f64>) -> Self {
        let buckets = bounds.iter().map(|_| AtomicU64::new(0)).collect();
        Self {
            buckets,
            bucket_bounds: bounds,
            sum: AtomicU64::new(0),
            count: AtomicU64::new(0),
            name: name.to_string(),
        }
    }

    pub fn observe(&self, value: f64) {
        self.sum
            .fetch_add((value * 1000.0) as u64, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);

        for (i, bound) in self.bucket_bounds.iter().enumerate() {
            if value <= *bound {
                self.buckets[i].fetch_add(1, Ordering::Relaxed);
                break;
            }
        }
    }
}

/// Metrics registry
pub struct MetricsRegistry {
    counters: RwLock<HashMap<String, Arc<Counter>>>,
    gauges: RwLock<HashMap<String, Arc<Gauge>>>,
    histograms: RwLock<HashMap<String, Arc<Histogram>>>,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self {
            counters: RwLock::new(HashMap::new()),
            gauges: RwLock::new(HashMap::new()),
            histograms: RwLock::new(HashMap::new()),
        }
    }

    pub async fn counter(&self, name: &str) -> Arc<Counter> {
        let mut counters = self.counters.write().await;
        counters
            .entry(name.to_string())
            .or_insert_with(|| Arc::new(Counter::new(name)))
            .clone()
    }

    pub async fn gauge(&self, name: &str) -> Arc<Gauge> {
        let mut gauges = self.gauges.write().await;
        gauges
            .entry(name.to_string())
            .or_insert_with(|| Arc::new(Gauge::new(name)))
            .clone()
    }

    pub async fn histogram(&self, name: &str) -> Arc<Histogram> {
        let bounds = vec![
            0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
        ];
        let mut histograms = self.histograms.write().await;
        histograms
            .entry(name.to_string())
            .or_insert_with(|| Arc::new(Histogram::new(name, bounds)))
            .clone()
    }

    /// Export metrics in Prometheus format
    pub async fn export_prometheus(&self) -> String {
        let mut output = String::new();

        let counters = self.counters.read().await;
        for (name, counter) in counters.iter() {
            output.push_str(&format!("# TYPE {} counter\n", name));
            output.push_str(&format!("{} {}\n", name, counter.get()));
        }

        let gauges = self.gauges.read().await;
        for (name, gauge) in gauges.iter() {
            output.push_str(&format!("# TYPE {} gauge\n", name));
            output.push_str(&format!("{} {}\n", name, gauge.get()));
        }

        output
    }
}

/// Distributed tracing
pub struct Tracer {
    spans: RwLock<HashMap<String, Span>>,
    slow_queries: RwLock<Vec<SlowQuery>>,
    slow_query_threshold_ms: u64,
}

impl Tracer {
    pub fn new(slow_query_threshold_ms: u64) -> Self {
        Self {
            spans: RwLock::new(HashMap::new()),
            slow_queries: RwLock::new(Vec::new()),
            slow_query_threshold_ms,
        }
    }

    pub async fn start_span(
        &self,
        trace_id: &str,
        operation: &str,
        parent: Option<&str>,
    ) -> String {
        let span_id = uuid::Uuid::new_v4().to_string();
        let span = Span {
            trace_id: trace_id.to_string(),
            span_id: span_id.clone(),
            parent_span_id: parent.map(|s| s.to_string()),
            operation_name: operation.to_string(),
            start_time: chrono::Utc::now().timestamp_millis(),
            end_time: None,
            status: SpanStatus::InProgress,
            attributes: HashMap::new(),
        };

        let mut spans = self.spans.write().await;
        spans.insert(span_id.clone(), span);
        span_id
    }

    pub async fn end_span(&self, span_id: &str, status: SpanStatus) {
        let mut spans = self.spans.write().await;
        if let Some(span) = spans.get_mut(span_id) {
            span.end_time = Some(chrono::Utc::now().timestamp_millis());
            span.status = status;
        }
    }

    pub async fn record_slow_query(
        &self,
        query: &str,
        execution_time_ms: u64,
        user_id: Option<&str>,
    ) {
        if execution_time_ms >= self.slow_query_threshold_ms {
            let mut slow_queries = self.slow_queries.write().await;
            slow_queries.push(SlowQuery {
                query: query.to_string(),
                execution_time_ms,
                timestamp: chrono::Utc::now().timestamp(),
                user_id: user_id.map(|s| s.to_string()),
            });

            // Keep only last 1000 slow queries
            if slow_queries.len() > 1000 {
                slow_queries.remove(0);
            }
        }
    }

    pub async fn get_slow_queries(&self, limit: usize) -> Vec<SlowQuery> {
        let queries = self.slow_queries.read().await;
        queries.iter().rev().take(limit).cloned().collect()
    }
}

/// Bounded ring buffer of recent query timings for live observability.
pub struct QueryTimingRing {
    entries: RwLock<VecDeque<SlowQuery>>,
    capacity: usize,
    threshold_ms: u64,
}

impl QueryTimingRing {
    pub fn new(capacity: usize, threshold_ms: u64) -> Self {
        Self {
            entries: RwLock::new(VecDeque::with_capacity(capacity)),
            capacity,
            threshold_ms,
        }
    }

    pub async fn record(&self, query: &str, execution_time_ms: u64, user_id: Option<String>) {
        if self.capacity == 0 {
            return;
        }
        let mut entries = self.entries.write().await;
        while entries.len() >= self.capacity {
            entries.pop_front();
        }
        entries.push_back(SlowQuery {
            query: query.to_string(),
            execution_time_ms,
            timestamp: chrono::Utc::now().timestamp(),
            user_id,
        });
    }

    pub async fn slow_queries(&self, limit: usize) -> Vec<SlowQuery> {
        let entries = self.entries.read().await;
        entries
            .iter()
            .rev()
            .filter(|q| q.execution_time_ms >= self.threshold_ms)
            .take(limit)
            .cloned()
            .collect()
    }

    pub async fn recent(&self, limit: usize) -> Vec<SlowQuery> {
        let entries = self.entries.read().await;
        entries.iter().rev().take(limit).cloned().collect()
    }

    pub async fn count(&self) -> usize {
        self.entries.read().await.len()
    }
}

/// Captured HTTP/API traffic entry for live observability and debugging.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrafficEntry {
    pub id: String,
    pub method: String,
    pub path: String,
    pub status_code: u16,
    pub duration_ms: u64,
    pub request_bytes: u64,
    pub response_bytes: u64,
    pub timestamp: i64,
}

/// Bounded ring buffer of recent traffic entries with status-range filtering.
pub struct TrafficCapture {
    entries: RwLock<VecDeque<TrafficEntry>>,
    capacity: usize,
}

impl TrafficCapture {
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: RwLock::new(VecDeque::with_capacity(capacity)),
            capacity,
        }
    }

    pub async fn record(&self, entry: TrafficEntry) {
        if self.capacity == 0 {
            return;
        }
        let mut entries = self.entries.write().await;
        while entries.len() >= self.capacity {
            entries.pop_front();
        }
        entries.push_back(entry);
    }

    pub async fn recent(&self, limit: usize) -> Vec<TrafficEntry> {
        let entries = self.entries.read().await;
        entries.iter().rev().take(limit).cloned().collect()
    }

    pub async fn filter_by_status(
        &self,
        min_status: u16,
        max_status: u16,
        limit: usize,
    ) -> Vec<TrafficEntry> {
        let entries = self.entries.read().await;
        entries
            .iter()
            .rev()
            .filter(|e| e.status_code >= min_status && e.status_code <= max_status)
            .take(limit)
            .cloned()
            .collect()
    }

    pub async fn clear(&self) {
        self.entries.write().await.clear();
    }

    pub async fn count(&self) -> usize {
        self.entries.read().await.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.entries.read().await.is_empty()
    }
}

/// Complete observability system
pub struct Observability {
    pub metrics: MetricsRegistry,
    pub tracer: Tracer,
}

impl Observability {
    pub fn new() -> Self {
        Self {
            metrics: MetricsRegistry::new(),
            tracer: Tracer::new(1000), // 1 second threshold
        }
    }
}

impl Default for Observability {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_query_timing_ring_bounds_and_filtering() {
        let ring = QueryTimingRing::new(3, 100);
        assert_eq!(ring.count().await, 0);

        ring.record("SELECT 1", 10, Some("u1".to_string())).await;
        ring.record("SELECT * FROM a", 150, Some("u2".to_string()))
            .await;
        ring.record("SELECT 2", 50, None).await;
        assert_eq!(ring.count().await, 3);

        // Exceeding capacity evicts the oldest entry ("SELECT 1").
        ring.record("SELECT * FROM b", 250, Some("u3".to_string()))
            .await;
        assert_eq!(ring.count().await, 3);

        let recent = ring.recent(2).await;
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0].query, "SELECT * FROM b");
        assert_eq!(recent[1].query, "SELECT 2");

        let slow = ring.slow_queries(10).await;
        assert_eq!(slow.len(), 2);
        assert_eq!(slow[0].query, "SELECT * FROM b");
        assert_eq!(slow[0].execution_time_ms, 250);
        assert_eq!(slow[1].query, "SELECT * FROM a");
        assert_eq!(slow[1].execution_time_ms, 150);

        let slow_limited = ring.slow_queries(1).await;
        assert_eq!(slow_limited.len(), 1);
        assert_eq!(slow_limited[0].query, "SELECT * FROM b");
    }

    #[tokio::test]
    async fn test_query_timing_ring_zero_capacity() {
        let ring = QueryTimingRing::new(0, 10);
        ring.record("SELECT 1", 500, None).await;
        assert_eq!(ring.count().await, 0);
        assert!(ring.recent(5).await.is_empty());
        assert!(ring.slow_queries(5).await.is_empty());
    }

    fn make_traffic_entry(
        id: &str,
        method: &str,
        path: &str,
        status_code: u16,
        duration_ms: u64,
    ) -> TrafficEntry {
        TrafficEntry {
            id: id.to_string(),
            method: method.to_string(),
            path: path.to_string(),
            status_code,
            duration_ms,
            request_bytes: 128,
            response_bytes: 512,
            timestamp: 1_700_000_000,
        }
    }

    #[tokio::test]
    async fn test_traffic_capture_bounds_and_ordering() {
        let capture = TrafficCapture::new(3);
        assert!(capture.is_empty().await);
        assert_eq!(capture.count().await, 0);

        capture
            .record(make_traffic_entry("1", "GET", "/a", 200, 10))
            .await;
        capture
            .record(make_traffic_entry("2", "POST", "/b", 201, 20))
            .await;
        capture
            .record(make_traffic_entry("3", "GET", "/c", 404, 15))
            .await;
        assert!(!capture.is_empty().await);
        assert_eq!(capture.count().await, 3);

        // Recording a 4th entry evicts the oldest ("1").
        capture
            .record(make_traffic_entry("4", "GET", "/d", 500, 80))
            .await;
        assert_eq!(capture.count().await, 3);

        let all = capture.recent(10).await;
        let ids: Vec<&str> = all.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ids, vec!["4", "3", "2"]);

        let limited = capture.recent(2).await;
        let limited_ids: Vec<&str> = limited.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(limited_ids, vec!["4", "3"]);

        assert!(capture.recent(0).await.is_empty());
    }

    #[tokio::test]
    async fn test_traffic_capture_filter_by_status_and_clear() {
        let capture = TrafficCapture::new(10);
        capture
            .record(make_traffic_entry("1", "GET", "/ok", 200, 5))
            .await;
        capture
            .record(make_traffic_entry("2", "POST", "/create", 201, 12))
            .await;
        capture
            .record(make_traffic_entry("3", "GET", "/missing", 404, 8))
            .await;
        capture
            .record(make_traffic_entry("4", "POST", "/fail", 500, 40))
            .await;
        capture
            .record(make_traffic_entry("5", "GET", "/down", 503, 90))
            .await;

        let server_errors = capture.filter_by_status(500, 599, 10).await;
        let err_ids: Vec<&str> = server_errors.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(err_ids, vec!["5", "4"]);

        let server_errors_limited = capture.filter_by_status(500, 599, 1).await;
        assert_eq!(server_errors_limited.len(), 1);
        assert_eq!(server_errors_limited[0].id, "5");
        assert_eq!(server_errors_limited[0].status_code, 503);

        let client_errors = capture.filter_by_status(400, 499, 10).await;
        assert_eq!(client_errors.len(), 1);
        assert_eq!(client_errors[0].id, "3");

        let ok = capture.filter_by_status(200, 201, 10).await;
        let ok_ids: Vec<&str> = ok.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ok_ids, vec!["2", "1"]);

        assert!(capture.filter_by_status(599, 500, 10).await.is_empty());

        capture.clear().await;
        assert!(capture.is_empty().await);
        assert_eq!(capture.count().await, 0);
        assert!(capture.recent(10).await.is_empty());
    }

    #[tokio::test]
    async fn test_traffic_capture_zero_capacity() {
        let capture = TrafficCapture::new(0);
        capture
            .record(make_traffic_entry("1", "GET", "/a", 500, 10))
            .await;
        assert!(capture.is_empty().await);
        assert_eq!(capture.count().await, 0);
        assert!(capture.recent(5).await.is_empty());
        assert!(capture.filter_by_status(500, 599, 5).await.is_empty());
    }
}
