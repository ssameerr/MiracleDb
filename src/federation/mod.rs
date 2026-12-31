//! Federation Module - Multi-tenant and cross-cluster queries

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Tenant configuration
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Tenant {
    pub id: String,
    pub name: String,
    pub schema: Option<String>,
    pub resource_quota: ResourceQuota,
    pub enabled: bool,
    pub created_at: i64,
}

/// Resource quota for tenant
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResourceQuota {
    pub max_storage_bytes: u64,
    pub max_queries_per_minute: u32,
    pub max_connections: u32,
    pub max_cpu_percent: u8,
    pub max_memory_bytes: u64,
}

impl Default for ResourceQuota {
    fn default() -> Self {
        Self {
            max_storage_bytes: 10 * 1024 * 1024 * 1024, // 10 GB
            max_queries_per_minute: 1000,
            max_connections: 100,
            max_cpu_percent: 25,
            max_memory_bytes: 4 * 1024 * 1024 * 1024, // 4 GB
        }
    }
}

/// Remote cluster for federation
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RemoteCluster {
    pub id: String,
    pub name: String,
    pub endpoint: String,
    pub auth_token: Option<String>,
    pub enabled: bool,
    pub latency_ms: Option<u32>,
}

/// Tenant usage statistics
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct TenantUsage {
    pub storage_bytes: u64,
    pub queries_last_minute: u32,
    pub active_connections: u32,
    #[serde(default)]
    pub tenant_id: String,
    #[serde(default)]
    pub queries: u64,
    #[serde(default)]
    pub rows_scanned: u64,
    #[serde(default)]
    pub bytes_returned: u64,
    #[serde(default)]
    pub estimated_cost_usd: f64,
}

/// Pricing rates used by [`UsageTracker`] to estimate per-tenant cost in USD.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct UsageRates {
    pub cost_per_query_usd: f64,
    pub cost_per_million_rows_usd: f64,
    pub cost_per_gb_usd: f64,
}

impl Default for UsageRates {
    fn default() -> Self {
        Self {
            cost_per_query_usd: 0.0001,      // $0.10 per 1,000 queries
            cost_per_million_rows_usd: 0.50, // $0.50 per 1M rows scanned
            cost_per_gb_usd: 0.05,           // $0.05 per GiB returned
        }
    }
}

fn estimate_cost_usd(
    rates: &UsageRates,
    queries: u64,
    rows_scanned: u64,
    bytes_returned: u64,
) -> f64 {
    const BYTES_PER_GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    (queries as f64) * rates.cost_per_query_usd
        + (rows_scanned as f64 / 1_000_000.0) * rates.cost_per_million_rows_usd
        + (bytes_returned as f64 / BYTES_PER_GIB) * rates.cost_per_gb_usd
}

/// Thread-safe per-tenant query metering and cost estimator.
#[derive(Clone, Debug)]
pub struct UsageTracker {
    rates: UsageRates,
    usage: Arc<parking_lot::RwLock<HashMap<String, TenantUsage>>>,
}

impl UsageTracker {
    pub fn new() -> Self {
        Self::with_rates(UsageRates::default())
    }

    pub fn with_rates(rates: UsageRates) -> Self {
        Self {
            rates,
            usage: Arc::new(parking_lot::RwLock::new(HashMap::new())),
        }
    }

    pub fn rates(&self) -> &UsageRates {
        &self.rates
    }

    /// Record a single executed query for `tenant_id` and update estimated cost.
    pub fn record_usage(&self, tenant_id: &str, rows_scanned: u64, bytes_returned: u64) {
        let mut usage = self.usage.write();
        let entry = usage.entry(tenant_id.to_string()).or_insert_with(|| {
            TenantUsage {
                tenant_id: tenant_id.to_string(),
                ..Default::default()
            }
        });

        entry.queries = entry.queries.saturating_add(1);
        entry.rows_scanned = entry.rows_scanned.saturating_add(rows_scanned);
        entry.bytes_returned = entry.bytes_returned.saturating_add(bytes_returned);
        entry.estimated_cost_usd = estimate_cost_usd(
            &self.rates,
            entry.queries,
            entry.rows_scanned,
            entry.bytes_returned,
        );
    }

    /// Get accumulated usage for a tenant.
    pub fn get_usage(&self, tenant_id: &str) -> Option<TenantUsage> {
        self.usage.read().get(tenant_id).cloned()
    }

    /// List usage for all tracked tenants, sorted by `tenant_id`.
    pub fn list_usage(&self) -> Vec<TenantUsage> {
        let mut items: Vec<TenantUsage> = self.usage.read().values().cloned().collect();
        items.sort_by(|a, b| a.tenant_id.cmp(&b.tenant_id));
        items
    }

    /// Reset and remove accumulated usage for a tenant, returning the previous snapshot.
    pub fn reset_tenant(&self, tenant_id: &str) -> Option<TenantUsage> {
        self.usage.write().remove(tenant_id)
    }
}

impl Default for UsageTracker {
    fn default() -> Self {
        Self::new()
    }
}

struct SqlToken {
    start: usize,
    end: usize,
    upper: String,
}

/// Tokenize top-level (`paren_depth == 0`) SQL words up to the first top-level `;`.
/// Respects single-quoted literals (`''`), double-quoted identifiers (`""`),
/// line comments (`--`), and block comments (`/* ... */`).
fn scan_top_level_tokens(sql: &str) -> (Vec<SqlToken>, usize) {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut paren_depth: usize = 0;
    let mut tokens = Vec::new();
    let mut stmt_end = len;

    while i < len {
        let b = bytes[i];

        // Line comment: -- ...\n
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }

        // Block comment: /* ... */
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = if i + 1 < len { i + 2 } else { len };
            continue;
        }

        // Single-quoted string literal with '' escape
        if b == b'\'' {
            i += 1;
            while i < len {
                if bytes[i] == b'\'' {
                    if i + 1 < len && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }

        // Double-quoted identifier with "" escape
        if b == b'"' {
            i += 1;
            while i < len {
                if bytes[i] == b'"' {
                    if i + 1 < len && bytes[i + 1] == b'"' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }

        if b == b'(' {
            paren_depth += 1;
            i += 1;
            continue;
        }

        if b == b')' {
            paren_depth = paren_depth.saturating_sub(1);
            i += 1;
            continue;
        }

        if b == b';' && paren_depth == 0 {
            stmt_end = i;
            break;
        }

        if paren_depth == 0 && (b.is_ascii_alphabetic() || b == b'_') {
            let start = i;
            let preceded_by_dot = start > 0 && bytes[start - 1] == b'.';
            i += 1;
            while i < len
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
            {
                i += 1;
            }
            if !preceded_by_dot {
                tokens.push(SqlToken {
                    start,
                    end: i,
                    upper: sql[start..i].to_ascii_uppercase(),
                });
            }
            continue;
        }

        i += 1;
    }

    (tokens, stmt_end)
}

fn is_clause_boundary(tokens: &[SqlToken], idx: usize) -> bool {
    match tokens[idx].upper.as_str() {
        "HAVING" | "LIMIT" | "OFFSET" | "FETCH" | "RETURNING" | "WINDOW" | "UNION"
        | "INTERSECT" | "EXCEPT" => true,
        "GROUP" | "ORDER" => tokens
            .get(idx + 1)
            .map(|t| t.upper == "BY")
            .unwrap_or(false),
        _ => false,
    }
}

/// Inject a row-level security predicate (`"<tenant_column>" = '<escaped_tenant_id>'`)
/// into `SELECT`, `UPDATE`, or `DELETE` statements while preserving `WHERE`,
/// `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, and `OFFSET` clauses.
///
/// Identifiers are escaped with doubled double-quotes (`""`) and tenant IDs with
/// doubled single-quotes (`''`). Existing `WHERE` predicates are parenthesized so
/// top-level `OR` clauses cannot bypass the tenant filter. Non-DML statements
/// (anything not starting with `SELECT`, `UPDATE`, or `DELETE`) are returned unchanged.
pub fn apply_rls_filter(sql: &str, tenant_column: &str, tenant_id: &str) -> String {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return sql.to_string();
    }

    let (tokens, stmt_end) = scan_top_level_tokens(trimmed);
    let Some(first) = tokens.first() else {
        return sql.to_string();
    };

    if !matches!(first.upper.as_str(), "SELECT" | "UPDATE" | "DELETE") {
        return sql.to_string();
    }

    let escaped_col = tenant_column.replace('"', "\"\"");
    let escaped_tenant = tenant_id.replace('\'', "''");
    let predicate = format!("\"{}\" = '{}'", escaped_col, escaped_tenant);

    let body = &trimmed[..stmt_end];
    let tail = &trimmed[stmt_end..];

    if let Some((where_idx, where_tok)) = tokens
        .iter()
        .enumerate()
        .find(|(_, t)| t.upper == "WHERE")
    {
        let clause_start = tokens
            .iter()
            .enumerate()
            .skip(where_idx + 1)
            .find(|(idx, _)| is_clause_boundary(&tokens, *idx))
            .map(|(_, t)| t.start)
            .unwrap_or(body.len());

        let before_where_end = &body[..where_tok.end];
        let existing_cond = body[where_tok.end..clause_start].trim();
        let after_clause = body[clause_start..].trim_end();

        let filtered = if existing_cond.is_empty() {
            format!("{} {}", before_where_end, predicate)
        } else {
            format!("{} ({}) AND {}", before_where_end, existing_cond, predicate)
        };

        if after_clause.is_empty() {
            format!("{}{}", filtered, tail)
        } else {
            format!("{} {}{}", filtered, after_clause, tail)
        }
    } else {
        let clause_start = tokens
            .iter()
            .enumerate()
            .skip(1)
            .find(|(idx, _)| is_clause_boundary(&tokens, *idx))
            .map(|(_, t)| t.start)
            .unwrap_or(body.len());

        let before = body[..clause_start].trim_end();
        let after = body[clause_start..].trim_end();

        if after.is_empty() {
            format!("{} WHERE {}{}", before, predicate, tail)
        } else {
            format!("{} WHERE {} {}{}", before, predicate, after, tail)
        }
    }
}

/// Execute a SQL query against a remote MiracleDb cluster via `POST {endpoint}/api/v1/query`.
///
/// Uses a 10-second HTTP timeout, sends `{ "sql": sql }` as JSON, and attaches an
/// `Authorization: Bearer <token>` header when `bearer_token` is `Some` and non-empty.
pub async fn execute_remote_query(
    endpoint: &str,
    sql: &str,
    bearer_token: Option<&str>,
) -> Result<serde_json::Value, String> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|e| format!("Failed to build HTTP client: {}", e))?;

    let url = format!("{}/api/v1/query", endpoint.trim_end_matches('/'));
    let mut request = client.post(&url).json(&serde_json::json!({ "sql": sql }));

    if let Some(token) = bearer_token.filter(|t| !t.is_empty()) {
        request = request.bearer_auth(token);
    }

    let response = request
        .send()
        .await
        .map_err(|e| format!("Remote query request to {} failed: {}", url, e))?;

    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|e| format!("Failed to read response body from {}: {}", url, e))?;

    if !status.is_success() {
        return Err(format!(
            "Remote query to {} returned HTTP {}: {}",
            url, status, body
        ));
    }

    serde_json::from_str(&body).map_err(|e| {
        format!(
            "Failed to parse JSON response from {}: {} (body: {})",
            url, e, body
        )
    })
}

/// Federation manager
pub struct FederationManager {
    tenants: RwLock<HashMap<String, Tenant>>,
    tenant_usage: RwLock<HashMap<String, TenantUsage>>,
    remote_clusters: RwLock<HashMap<String, RemoteCluster>>,
    current_tenant: RwLock<Option<String>>,
}

impl FederationManager {
    pub fn new() -> Self {
        Self {
            tenants: RwLock::new(HashMap::new()),
            tenant_usage: RwLock::new(HashMap::new()),
            remote_clusters: RwLock::new(HashMap::new()),
            current_tenant: RwLock::new(None),
        }
    }

    /// Create a new tenant
    pub async fn create_tenant(&self, tenant: Tenant) -> Result<(), String> {
        let mut tenants = self.tenants.write().await;
        if tenants.contains_key(&tenant.id) {
            return Err("Tenant already exists".to_string());
        }
        tenants.insert(tenant.id.clone(), tenant);
        Ok(())
    }

    /// Set current tenant context (for row-level security)
    pub async fn set_tenant_context(&self, tenant_id: Option<&str>) {
        let mut current = self.current_tenant.write().await;
        *current = tenant_id.map(|s| s.to_string());
    }

    /// Get current tenant context
    pub async fn get_tenant_context(&self) -> Option<String> {
        let current = self.current_tenant.read().await;
        current.clone()
    }

    /// Check if operation is within quota
    pub async fn check_quota(&self, tenant_id: &str) -> Result<(), String> {
        let tenants = self.tenants.read().await;
        let tenant = tenants.get(tenant_id).ok_or("Tenant not found")?;

        let usage = self.tenant_usage.read().await;
        let current_usage = usage.get(tenant_id).cloned().unwrap_or_default();

        if current_usage.storage_bytes > tenant.resource_quota.max_storage_bytes {
            return Err("Storage quota exceeded".to_string());
        }

        if current_usage.queries_last_minute > tenant.resource_quota.max_queries_per_minute {
            return Err("Query rate limit exceeded".to_string());
        }

        if current_usage.active_connections > tenant.resource_quota.max_connections {
            return Err("Connection limit exceeded".to_string());
        }

        Ok(())
    }

    /// Update tenant usage
    pub async fn record_usage(&self, tenant_id: &str, storage_delta: i64, query: bool) {
        let mut usage = self.tenant_usage.write().await;
        let current = usage
            .entry(tenant_id.to_string())
            .or_insert_with(TenantUsage::default);

        if storage_delta > 0 {
            current.storage_bytes += storage_delta as u64;
        } else {
            current.storage_bytes = current
                .storage_bytes
                .saturating_sub((-storage_delta) as u64);
        }

        if query {
            current.queries_last_minute += 1;
        }
    }

    /// Register remote cluster for federation
    pub async fn register_cluster(&self, cluster: RemoteCluster) {
        let mut clusters = self.remote_clusters.write().await;
        clusters.insert(cluster.id.clone(), cluster);
    }

    /// Execute federated query across clusters
    pub async fn federated_query(
        &self,
        query: &str,
        cluster_ids: &[String],
    ) -> Result<Vec<serde_json::Value>, String> {
        let clusters: Vec<RemoteCluster> = {
            let guard = self.remote_clusters.read().await;
            let mut selected = Vec::with_capacity(cluster_ids.len());
            for cluster_id in cluster_ids {
                let cluster = guard
                    .get(cluster_id)
                    .ok_or_else(|| format!("Cluster {} not found", cluster_id))?;
                if cluster.enabled {
                    selected.push(cluster.clone());
                }
            }
            selected
        };

        let mut results = Vec::new();
        for cluster in clusters {
            let response =
                execute_remote_query(&cluster.endpoint, query, cluster.auth_token.as_deref())
                    .await?;
            results.push(serde_json::json!({
                "cluster": cluster.id,
                "status": "executed",
                "rows": response.get("rows").cloned().unwrap_or(response),
            }));
        }

        Ok(results)
    }

    /// Get all tenants
    pub async fn list_tenants(&self) -> Vec<Tenant> {
        let tenants = self.tenants.read().await;
        tenants.values().cloned().collect()
    }

    /// Get tenant by ID
    pub async fn get_tenant(&self, tenant_id: &str) -> Option<Tenant> {
        let tenants = self.tenants.read().await;
        tenants.get(tenant_id).cloned()
    }

    /// Delete tenant
    pub async fn delete_tenant(&self, tenant_id: &str) -> Result<(), String> {
        let mut tenants = self.tenants.write().await;
        tenants.remove(tenant_id).ok_or("Tenant not found")?;
        Ok(())
    }

    /// List remote clusters
    pub async fn list_clusters(&self) -> Vec<RemoteCluster> {
        let clusters = self.remote_clusters.read().await;
        clusters.values().cloned().collect()
    }
}

impl Default for FederationManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn read_http_request(socket: &mut tokio::net::TcpStream) -> (String, String, String) {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];

        let header_end = loop {
            let n = socket.read(&mut tmp).await.expect("read request headers");
            assert!(n > 0, "unexpected EOF while reading HTTP headers");
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
        };

        let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let request_line = headers.lines().next().unwrap_or_default().to_string();

        let content_length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                if name.eq_ignore_ascii_case("content-length") {
                    value.trim().parse::<usize>().ok()
                } else {
                    None
                }
            })
            .unwrap_or(0);

        let body_start = header_end + 4;
        while buf.len() < body_start + content_length {
            let n = socket.read(&mut tmp).await.expect("read request body");
            assert!(n > 0, "unexpected EOF while reading HTTP body");
            buf.extend_from_slice(&tmp[..n]);
        }

        let body = String::from_utf8_lossy(&buf[body_start..body_start + content_length])
            .to_string();
        (request_line, headers, body)
    }

    async fn write_http_response(
        socket: &mut tokio::net::TcpStream,
        status: &str,
        content_type: &str,
        body: &str,
    ) {
        let response = format!(
            "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            status,
            content_type,
            body.len(),
            body
        );
        socket
            .write_all(response.as_bytes())
            .await
            .expect("write HTTP response");
        let _ = socket.shutdown().await;
    }

    #[test]
    fn test_apply_rls_filter_plain_select() {
        assert_eq!(
            apply_rls_filter("SELECT * FROM users", "tenant_id", "acme"),
            "SELECT * FROM users WHERE \"tenant_id\" = 'acme'"
        );
        assert_eq!(
            apply_rls_filter("  SELECT id, name FROM users;  ", "tenant_id", "acme"),
            "SELECT id, name FROM users WHERE \"tenant_id\" = 'acme';"
        );
    }

    #[test]
    fn test_apply_rls_filter_existing_where_and_or_precedence() {
        assert_eq!(
            apply_rls_filter(
                "SELECT * FROM users WHERE active = true",
                "tenant_id",
                "t1"
            ),
            "SELECT * FROM users WHERE (active = true) AND \"tenant_id\" = 't1'"
        );
        assert_eq!(
            apply_rls_filter(
                "SELECT * FROM users WHERE role = 'admin' OR role = 'owner'",
                "tenant_id",
                "t1"
            ),
            "SELECT * FROM users WHERE (role = 'admin' OR role = 'owner') AND \"tenant_id\" = 't1'"
        );
    }

    #[test]
    fn test_apply_rls_filter_clauses_order_by_limit_group_having_offset() {
        assert_eq!(
            apply_rls_filter(
                "SELECT * FROM orders ORDER BY created_at DESC LIMIT 10",
                "tenant_id",
                "t1"
            ),
            "SELECT * FROM orders WHERE \"tenant_id\" = 't1' ORDER BY created_at DESC LIMIT 10"
        );
        assert_eq!(
            apply_rls_filter(
                "SELECT * FROM orders WHERE total > 50 ORDER BY id LIMIT 5 OFFSET 10;",
                "tenant_id",
                "t1"
            ),
            "SELECT * FROM orders WHERE (total > 50) AND \"tenant_id\" = 't1' ORDER BY id LIMIT 5 OFFSET 10;"
        );
        assert_eq!(
            apply_rls_filter(
                "SELECT dept, COUNT(*) FROM emp GROUP BY dept HAVING COUNT(*) > 1 ORDER BY dept LIMIT 20 OFFSET 5",
                "tenant_id",
                "t1"
            ),
            "SELECT dept, COUNT(*) FROM emp WHERE \"tenant_id\" = 't1' GROUP BY dept HAVING COUNT(*) > 1 ORDER BY dept LIMIT 20 OFFSET 5"
        );
        assert_eq!(
            apply_rls_filter(
                "SELECT dept, COUNT(*) FROM emp WHERE status = 'ok' GROUP BY dept HAVING COUNT(*) > 1",
                "tenant_id",
                "t1"
            ),
            "SELECT dept, COUNT(*) FROM emp WHERE (status = 'ok') AND \"tenant_id\" = 't1' GROUP BY dept HAVING COUNT(*) > 1"
        );
    }

    #[test]
    fn test_apply_rls_filter_quote_escaping() {
        assert_eq!(
            apply_rls_filter(
                "SELECT * FROM orders",
                "ten\"ant_id",
                "o'brien'; DROP TABLE orders; --"
            ),
            "SELECT * FROM orders WHERE \"ten\"\"ant_id\" = 'o''brien''; DROP TABLE orders; --'"
        );
    }

    #[test]
    fn test_apply_rls_filter_update_delete_and_edge_cases() {
        assert_eq!(
            apply_rls_filter("UPDATE orders SET status = 'done'", "tenant_id", "t1"),
            "UPDATE orders SET status = 'done' WHERE \"tenant_id\" = 't1'"
        );
        assert_eq!(
            apply_rls_filter(
                "UPDATE orders SET status = 'done' WHERE id = 7",
                "tenant_id",
                "t1"
            ),
            "UPDATE orders SET status = 'done' WHERE (id = 7) AND \"tenant_id\" = 't1'"
        );
        assert_eq!(
            apply_rls_filter("DELETE FROM orders", "tenant_id", "t1"),
            "DELETE FROM orders WHERE \"tenant_id\" = 't1'"
        );
        assert_eq!(
            apply_rls_filter(
                "DELETE FROM orders WHERE id = 7 RETURNING id",
                "tenant_id",
                "t1"
            ),
            "DELETE FROM orders WHERE (id = 7) AND \"tenant_id\" = 't1' RETURNING id"
        );
        assert_eq!(
            apply_rls_filter(
                "SELECT * FROM (SELECT id FROM items WHERE active = true ORDER BY id LIMIT 1) sub ORDER BY sub.id",
                "tenant_id",
                "t1"
            ),
            "SELECT * FROM (SELECT id FROM items WHERE active = true ORDER BY id LIMIT 1) sub WHERE \"tenant_id\" = 't1' ORDER BY sub.id"
        );
        assert_eq!(
            apply_rls_filter(
                "SELECT * FROM notes WHERE body = 'hello ORDER BY world' LIMIT 3",
                "tenant_id",
                "t1"
            ),
            "SELECT * FROM notes WHERE (body = 'hello ORDER BY world') AND \"tenant_id\" = 't1' LIMIT 3"
        );
        assert_eq!(
            apply_rls_filter("SELECT t.limit FROM items t", "tenant_id", "t1"),
            "SELECT t.limit FROM items t WHERE \"tenant_id\" = 't1'"
        );
        assert_eq!(
            apply_rls_filter("INSERT INTO orders (id) VALUES (1)", "tenant_id", "t1"),
            "INSERT INTO orders (id) VALUES (1)"
        );
    }

    #[test]
    fn test_usage_tracker_billing_math_and_lifecycle() {
        let tracker = UsageTracker::new();
        assert!(tracker.get_usage("acme").is_none());

        let one_gib = 1024_u64 * 1024 * 1024;
        tracker.record_usage("acme", 400_000, one_gib / 2);
        tracker.record_usage("acme", 600_000, one_gib / 2);
        tracker.record_usage("beta", 200_000, 0);

        let acme = tracker.get_usage("acme").expect("acme usage exists");
        assert_eq!(acme.tenant_id, "acme");
        assert_eq!(acme.queries, 2);
        assert_eq!(acme.rows_scanned, 1_000_000);
        assert_eq!(acme.bytes_returned, one_gib);
        // 2 * 0.0001 + (1_000_000 / 1_000_000) * 0.50 + 1.0 * 0.05 = 0.5502
        let expected_acme = 0.5502;
        assert!(
            (acme.estimated_cost_usd - expected_acme).abs() < 1e-12,
            "expected {}, got {}",
            expected_acme,
            acme.estimated_cost_usd
        );

        let all = tracker.list_usage();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].tenant_id, "acme");
        assert_eq!(all[1].tenant_id, "beta");

        let removed = tracker.reset_tenant("acme").expect("removed acme");
        assert_eq!(removed.queries, 2);
        assert!(tracker.get_usage("acme").is_none());
        assert_eq!(tracker.list_usage().len(), 1);
    }

    #[test]
    fn test_usage_tracker_custom_rates() {
        let tracker = UsageTracker::with_rates(UsageRates {
            cost_per_query_usd: 0.01,
            cost_per_million_rows_usd: 2.0,
            cost_per_gb_usd: 0.10,
        });

        let two_gib = 2 * 1024_u64 * 1024 * 1024;
        tracker.record_usage("t1", 500_000, two_gib);
        let usage = tracker.get_usage("t1").expect("t1 usage exists");
        // 1 * 0.01 + 0.5 * 2.0 + 2.0 * 0.10 = 1.21
        assert!((usage.estimated_cost_usd - 1.21).abs() < 1e-12);
    }

    #[tokio::test]
    async fn test_execute_remote_query_success_with_bearer_token() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (req_line, headers, body) = read_http_request(&mut socket).await;
            assert!(
                req_line.starts_with("POST /api/v1/query "),
                "unexpected request line: {}",
                req_line
            );
            let auth_value = headers.lines().find_map(|l| {
                let (name, value) = l.split_once(':')?;
                name.eq_ignore_ascii_case("authorization")
                    .then(|| value.trim())
            });
            assert_eq!(auth_value, Some("Bearer secret-token"));
            let parsed_req: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(parsed_req, serde_json::json!({ "sql": "SELECT 1" }));

            write_http_response(
                &mut socket,
                "200 OK",
                "application/json",
                r#"{"rows":[{"v":1}]}"#,
            )
            .await;
        });

        let endpoint = format!("http://{}/", addr);
        let result = execute_remote_query(&endpoint, "SELECT 1", Some("secret-token"))
            .await
            .expect("remote query should succeed");
        assert_eq!(result, serde_json::json!({ "rows": [{ "v": 1 }] }));

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_execute_remote_query_without_token_and_non_2xx_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (req_line, headers, body) = read_http_request(&mut socket).await;
            assert!(req_line.starts_with("POST /api/v1/query "));
            assert!(
                !headers
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("authorization:")),
                "unexpected Authorization header: {}",
                headers
            );
            let parsed_req: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(parsed_req, serde_json::json!({ "sql": "BAD SQL" }));

            write_http_response(
                &mut socket,
                "400 Bad Request",
                "application/json",
                r#"{"error":"syntax error"}"#,
            )
            .await;
        });

        let endpoint = format!("http://{}", addr);
        let err = execute_remote_query(&endpoint, "BAD SQL", None)
            .await
            .expect_err("non-2xx response should return Err");
        assert!(err.contains("400"), "error should mention status: {}", err);
        assert!(
            err.contains("syntax error"),
            "error should include response body: {}",
            err
        );

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_execute_remote_query_network_failure() {
        // Bind then drop listener so the port is closed immediately.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let endpoint = format!("http://{}", addr);
        let err = execute_remote_query(&endpoint, "SELECT 1", None)
            .await
            .expect_err("closed port should return Err");
        assert!(
            err.contains("failed"),
            "error should describe failure: {}",
            err
        );
    }
}
