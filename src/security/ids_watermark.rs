//! Intrusion Detection System (IDS) and Data Watermarking
//!
//! Provides:
//! - Zero-width Unicode text watermarking with truncated HMAC-SHA256 authentication
//! - Row-level HMAC-SHA256 provenance fingerprinting
//! - Sliding-window brute-force detection and IP lockout
//! - Heuristic SQL injection inspection
//! - Sliding-window rate-burst anomaly detection

use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const SHA256_BLOCK_SIZE: usize = 64;
const WATERMARK_TAG_LEN: usize = 4;
const ZW_ZERO: char = '\u{200B}'; // Zero Width Space (bit 0)
const ZW_ONE: char = '\u{200C}'; // Zero Width Non-Joiner (bit 1)

/// Compute HMAC-SHA256 per RFC 2104 using `sha2::Sha256`.
fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut key_block = [0u8; SHA256_BLOCK_SIZE];
    if key.len() > SHA256_BLOCK_SIZE {
        let hashed = Sha256::digest(key);
        key_block[..hashed.len()].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; SHA256_BLOCK_SIZE];
    let mut opad = [0x5cu8; SHA256_BLOCK_SIZE];
    for i in 0..SHA256_BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let out = outer.finalize();

    let mut mac = [0u8; 32];
    mac.copy_from_slice(&out);
    mac
}

/// Constant-time byte slice equality check.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Encode bytes as MSB-first zero-width Unicode characters (`\u{200B}` = 0, `\u{200C}` = 1).
fn encode_zero_width(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 8 * ZW_ZERO.len_utf8());
    for &byte in bytes {
        for bit_idx in (0..8).rev() {
            if (byte >> bit_idx) & 1 == 1 {
                out.push(ZW_ONE);
            } else {
                out.push(ZW_ZERO);
            }
        }
    }
    out
}

/// Extract and decode MSB-first zero-width bits back into bytes.
fn decode_zero_width(text: &str) -> Option<Vec<u8>> {
    let bits: Vec<u8> = text
        .chars()
        .filter_map(|c| match c {
            ZW_ZERO => Some(0u8),
            ZW_ONE => Some(1u8),
            _ => None,
        })
        .collect();

    if bits.is_empty() || bits.len() % 8 != 0 {
        return None;
    }

    let mut bytes = Vec::with_capacity(bits.len() / 8);
    for chunk in bits.chunks_exact(8) {
        let mut byte = 0u8;
        for &bit in chunk {
            byte = (byte << 1) | bit;
        }
        bytes.push(byte);
    }
    Some(bytes)
}

/// Invisible text watermarking and row-level leak-provenance fingerprinting.
pub struct DataWatermark;

impl DataWatermark {
    /// Embed a deterministic zero-width Unicode (`\u{200B}`/`\u{200C}`) watermark
    /// encoding `watermark_id` followed by a 4-byte truncated HMAC-SHA256 tag.
    ///
    /// Any pre-existing watermark characters (`\u{200B}`/`\u{200C}`) are stripped
    /// before appending the new payload.
    pub fn embed_text_watermark(text: &str, watermark_id: &str, secret: &[u8]) -> String {
        let id_bytes = watermark_id.as_bytes();
        let mac = hmac_sha256(secret, id_bytes);

        let mut payload = Vec::with_capacity(id_bytes.len() + WATERMARK_TAG_LEN);
        payload.extend_from_slice(id_bytes);
        payload.extend_from_slice(&mac[..WATERMARK_TAG_LEN]);

        let clean = Self::strip_text_watermark(text);
        let encoded = encode_zero_width(&payload);
        format!("{clean}{encoded}")
    }

    /// Extract and authenticate a zero-width watermark from `watermarked`.
    ///
    /// Returns `Some(watermark_id)` only when the 4-byte HMAC-SHA256 tag matches
    /// `secret` and the payload bytes are valid UTF-8.
    pub fn extract_text_watermark(watermarked: &str, secret: &[u8]) -> Option<String> {
        let payload = decode_zero_width(watermarked)?;
        if payload.len() < WATERMARK_TAG_LEN {
            return None;
        }

        let split = payload.len() - WATERMARK_TAG_LEN;
        let (id_bytes, tag) = payload.split_at(split);
        let expected_mac = hmac_sha256(secret, id_bytes);

        if !ct_eq(tag, &expected_mac[..WATERMARK_TAG_LEN]) {
            return None;
        }

        String::from_utf8(id_bytes.to_vec()).ok()
    }

    /// Remove all watermark zero-width characters (`\u{200B}` and `\u{200C}`).
    pub fn strip_text_watermark(watermarked: &str) -> String {
        watermarked
            .chars()
            .filter(|&c| c != ZW_ZERO && c != ZW_ONE)
            .collect()
    }

    /// Compute a lowercase hex HMAC-SHA256 fingerprint for a row and tenant.
    ///
    /// Inputs are length-prefixed so distinct boundaries (e.g., `["ab", "c"]` vs
    /// `["a", "bc"]`) cannot collide.
    pub fn compute_row_fingerprint(row_values: &[&str], tenant_id: &str, secret: &[u8]) -> String {
        let mut message = Vec::new();
        message.extend_from_slice(&(tenant_id.len() as u64).to_be_bytes());
        message.extend_from_slice(tenant_id.as_bytes());
        message.extend_from_slice(&(row_values.len() as u64).to_be_bytes());
        for value in row_values {
            message.extend_from_slice(&(value.len() as u64).to_be_bytes());
            message.extend_from_slice(value.as_bytes());
        }

        hex::encode(hmac_sha256(secret, &message))
    }
}

/// Classification of an intrusion-detection alert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AlertType {
    BruteForce,
    SqlInjection,
    RateBurst,
}

impl fmt::Display for AlertType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AlertType::BruteForce => write!(f, "brute_force"),
            AlertType::SqlInjection => write!(f, "sql_injection"),
            AlertType::RateBurst => write!(f, "rate_burst"),
        }
    }
}

/// Severity level of an intrusion-detection alert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum AlertSeverity {
    Low,
    Medium,
    High,
    Critical,
}

impl fmt::Display for AlertSeverity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AlertSeverity::Low => write!(f, "low"),
            AlertSeverity::Medium => write!(f, "medium"),
            AlertSeverity::High => write!(f, "high"),
            AlertSeverity::Critical => write!(f, "critical"),
        }
    }
}

/// Security alert emitted by [`IntrusionDetector`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurityAlert {
    pub alert_type: AlertType,
    pub severity: AlertSeverity,
    pub source_ip: String,
    pub description: String,
    pub timestamp: DateTime<Utc>,
}

/// Tuning parameters for [`IntrusionDetector`].
#[derive(Debug, Clone)]
pub struct IntrusionConfig {
    /// Number of auth failures allowed within `auth_failure_window` before
    /// triggering a brute-force alert and blocking the source IP (alerts fire
    /// when `count > max_auth_failures`).
    pub max_auth_failures: usize,
    /// Sliding window for counting authentication failures.
    pub auth_failure_window: Duration,
    /// Duration for which a brute-force offending IP remains blocked.
    pub block_duration: Duration,
    /// Number of requests allowed within `rate_limit_window` before firing a
    /// rate-burst alert (alerts fire when `count > rate_limit_requests`).
    pub rate_limit_requests: usize,
    /// Sliding window for request rate monitoring.
    pub rate_limit_window: Duration,
}

impl Default for IntrusionConfig {
    fn default() -> Self {
        Self {
            max_auth_failures: 5,
            auth_failure_window: Duration::from_secs(60),
            block_duration: Duration::from_secs(300),
            rate_limit_requests: 100,
            rate_limit_window: Duration::from_secs(10),
        }
    }
}

#[derive(Default)]
struct DetectorState {
    auth_failures: HashMap<String, VecDeque<Instant>>,
    blocked_until: HashMap<String, Instant>,
    request_times: HashMap<String, VecDeque<Instant>>,
}

struct SqlPatterns {
    or_tautology: Regex,
    single_quoted_eq: Regex,
    double_quoted_eq: Regex,
    stacked_destructive: Regex,
    union_select: Regex,
}

fn sql_patterns() -> &'static SqlPatterns {
    static PATTERNS: OnceLock<SqlPatterns> = OnceLock::new();
    PATTERNS.get_or_init(|| SqlPatterns {
        or_tautology: Regex::new(r"(?i)\bOR\s+(?:(?P<a>\d+)\s*=\s*(?P<b>\d+)|(?P<bt>true))\b")
            .expect("valid or_tautology regex"),
        single_quoted_eq: Regex::new(r"'(?P<a>[^']+)'\s*=\s*'(?P<b>[^']+)'")
            .expect("valid single_quoted_eq regex"),
        double_quoted_eq: Regex::new(r#""(?P<a>[^"]+)"\s*=\s*"(?P<b>[^"]+)""#)
            .expect("valid double_quoted_eq regex"),
        stacked_destructive: Regex::new(
            r"(?i);\s*(?:DROP\s+(?:TABLE|DATABASE|SCHEMA|VIEW)|TRUNCATE\s+TABLE|DELETE\s+FROM|ALTER\s+TABLE)\b",
        )
        .expect("valid stacked_destructive regex"),
        union_select: Regex::new(r"(?i)\bUNION\s+(?:ALL\s+)?SELECT\b")
            .expect("valid union_select regex"),
    })
}

fn has_tautology(sql: &str, patterns: &SqlPatterns) -> bool {
    for caps in patterns.or_tautology.captures_iter(sql) {
        if caps.name("bt").is_some() {
            return true;
        }
        if let (Some(a), Some(b)) = (caps.name("a"), caps.name("b")) {
            if a.as_str() == b.as_str() {
                return true;
            }
        }
    }
    for caps in patterns.single_quoted_eq.captures_iter(sql) {
        if let (Some(a), Some(b)) = (caps.name("a"), caps.name("b")) {
            if a.as_str().eq_ignore_ascii_case(b.as_str()) {
                return true;
            }
        }
    }
    for caps in patterns.double_quoted_eq.captures_iter(sql) {
        if let (Some(a), Some(b)) = (caps.name("a"), caps.name("b")) {
            if a.as_str().eq_ignore_ascii_case(b.as_str()) {
                return true;
            }
        }
    }
    false
}

fn prune_window(entries: &mut VecDeque<Instant>, now: Instant, window: Duration) {
    while let Some(&front) = entries.front() {
        if now.saturating_duration_since(front) > window {
            entries.pop_front();
        } else {
            break;
        }
    }
}

/// Thread-safe sliding-window intrusion detector for auth, SQL, and request bursts.
pub struct IntrusionDetector {
    config: IntrusionConfig,
    state: Mutex<DetectorState>,
}

impl IntrusionDetector {
    /// Create a detector using [`IntrusionConfig::default`].
    pub fn new() -> Self {
        Self::with_config(IntrusionConfig::default())
    }

    /// Create a detector with custom thresholds and sliding windows.
    pub fn with_config(config: IntrusionConfig) -> Self {
        Self {
            config,
            state: Mutex::new(DetectorState::default()),
        }
    }

    /// Record a failed authentication attempt.
    ///
    /// Emits a [`AlertType::BruteForce`] alert and blocks `source_ip` when the
    /// number of failures within `auth_failure_window` exceeds
    /// `max_auth_failures`.
    pub fn record_auth_failure(&self, source_ip: &str, user: &str) -> Option<SecurityAlert> {
        let now = Instant::now();
        let mut state = self.state.lock();

        let failures = state
            .auth_failures
            .entry(source_ip.to_string())
            .or_default();
        prune_window(failures, now, self.config.auth_failure_window);
        failures.push_back(now);
        let count = failures.len();

        if count > self.config.max_auth_failures {
            state
                .blocked_until
                .insert(source_ip.to_string(), now + self.config.block_duration);
            return Some(SecurityAlert {
                alert_type: AlertType::BruteForce,
                severity: AlertSeverity::High,
                source_ip: source_ip.to_string(),
                description: format!(
                    "Brute-force detected for user '{user}' ({count} failures within {:?}); IP blocked for {:?}",
                    self.config.auth_failure_window, self.config.block_duration
                ),
                timestamp: Utc::now(),
            });
        }

        None
    }

    /// Return `true` if `source_ip` is currently blocked due to brute-force lockouts.
    pub fn is_ip_blocked(&self, source_ip: &str) -> bool {
        let now = Instant::now();
        let mut state = self.state.lock();
        match state.blocked_until.get(source_ip).copied() {
            Some(until) if now < until => true,
            Some(_) => {
                state.blocked_until.remove(source_ip);
                false
            }
            None => false,
        }
    }

    /// Inspect a SQL statement for common injection patterns:
    /// tautologies (`OR 1=1`, `'1'='1'`), stacked destructive commands
    /// (`; DROP TABLE`), `UNION SELECT`, and comment truncation (`--`, `/*`).
    pub fn inspect_sql(&self, source_ip: &str, sql: &str) -> Vec<SecurityAlert> {
        let patterns = sql_patterns();
        let now = Utc::now();
        let mut alerts = Vec::new();

        if has_tautology(sql, patterns) {
            alerts.push(SecurityAlert {
                alert_type: AlertType::SqlInjection,
                severity: AlertSeverity::High,
                source_ip: source_ip.to_string(),
                description: "SQL injection pattern detected: tautology expression".to_string(),
                timestamp: now,
            });
        }

        if patterns.stacked_destructive.is_match(sql) {
            alerts.push(SecurityAlert {
                alert_type: AlertType::SqlInjection,
                severity: AlertSeverity::Critical,
                source_ip: source_ip.to_string(),
                description: "SQL injection pattern detected: stacked destructive statement"
                    .to_string(),
                timestamp: now,
            });
        }

        if patterns.union_select.is_match(sql) {
            alerts.push(SecurityAlert {
                alert_type: AlertType::SqlInjection,
                severity: AlertSeverity::High,
                source_ip: source_ip.to_string(),
                description: "SQL injection pattern detected: UNION SELECT".to_string(),
                timestamp: now,
            });
        }

        let has_line_comment = sql.contains("--");
        let has_block_comment = sql.contains("/*");
        if has_line_comment || has_block_comment {
            let marker = match (has_line_comment, has_block_comment) {
                (true, true) => "-- and /*",
                (true, false) => "--",
                (false, true) => "/*",
                (false, false) => unreachable!(),
            };
            alerts.push(SecurityAlert {
                alert_type: AlertType::SqlInjection,
                severity: AlertSeverity::Medium,
                source_ip: source_ip.to_string(),
                description: format!("SQL injection pattern detected: comment truncation ({marker})"),
                timestamp: now,
            });
        }

        alerts
    }

    /// Record an incoming request and emit a [`AlertType::RateBurst`] alert if
    /// requests from `source_ip` within `rate_limit_window` exceed
    /// `rate_limit_requests`.
    pub fn record_request(&self, source_ip: &str) -> Option<SecurityAlert> {
        let now = Instant::now();
        let mut state = self.state.lock();

        let requests = state
            .request_times
            .entry(source_ip.to_string())
            .or_default();
        prune_window(requests, now, self.config.rate_limit_window);
        requests.push_back(now);
        let count = requests.len();

        if count > self.config.rate_limit_requests {
            return Some(SecurityAlert {
                alert_type: AlertType::RateBurst,
                severity: AlertSeverity::Medium,
                source_ip: source_ip.to_string(),
                description: format!(
                    "Rate burst detected: {count} requests within {:?}",
                    self.config.rate_limit_window
                ),
                timestamp: Utc::now(),
            });
        }

        None
    }
}

impl Default for IntrusionDetector {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_sha256_matches_rfc4231_test_case_2() {
        // RFC 4231 Section 4.3: key = "Jefe", data = "what do ya want for nothing?"
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex::encode(mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn watermark_roundtrip_and_strip() {
        let secret = b"super-secret-watermark-key";
        let text = "Confidential quarterly report";
        let wm_id = "tenant-42:export-9001";

        let watermarked = DataWatermark::embed_text_watermark(text, wm_id, secret);
        assert_ne!(watermarked, text);
        assert!(watermarked.starts_with(text));

        let extracted = DataWatermark::extract_text_watermark(&watermarked, secret);
        assert_eq!(extracted.as_deref(), Some(wm_id));

        let stripped = DataWatermark::strip_text_watermark(&watermarked);
        assert_eq!(stripped, text);
        assert_eq!(DataWatermark::extract_text_watermark(&stripped, secret), None);

        // Deterministic output
        assert_eq!(
            watermarked,
            DataWatermark::embed_text_watermark(text, wm_id, secret)
        );
    }

    #[test]
    fn watermark_rewatermark_replaces_previous() {
        let secret = b"key";
        let first = DataWatermark::embed_text_watermark("report", "id-1", secret);
        let second = DataWatermark::embed_text_watermark(&first, "id-2", secret);
        assert_eq!(
            DataWatermark::extract_text_watermark(&second, secret).as_deref(),
            Some("id-2")
        );
        assert_eq!(DataWatermark::strip_text_watermark(&second), "report");
    }

    #[test]
    fn watermark_rejects_wrong_secret() {
        let watermarked = DataWatermark::embed_text_watermark("data", "user-7", b"secret-a");
        assert_eq!(
            DataWatermark::extract_text_watermark(&watermarked, b"secret-b"),
            None
        );
    }

    #[test]
    fn watermark_rejects_tampered_bit() {
        let secret = b"integrity-key";
        let watermarked = DataWatermark::embed_text_watermark("payload", "wm-abc", secret);

        let mut chars: Vec<char> = watermarked.chars().collect();
        let idx = chars
            .iter()
            .position(|&c| c == ZW_ZERO || c == ZW_ONE)
            .expect("watermark must contain zero-width chars");
        chars[idx] = if chars[idx] == ZW_ZERO {
            ZW_ONE
        } else {
            ZW_ZERO
        };
        let tampered: String = chars.into_iter().collect();

        assert_eq!(DataWatermark::extract_text_watermark(&tampered, secret), None);
    }

    #[test]
    fn row_fingerprint_is_deterministic_and_boundary_safe() {
        let secret = b"fp-secret";
        let fp1 = DataWatermark::compute_row_fingerprint(&["ab", "c"], "t1", secret);
        let fp2 = DataWatermark::compute_row_fingerprint(&["ab", "c"], "t1", secret);
        let fp3 = DataWatermark::compute_row_fingerprint(&["a", "bc"], "t1", secret);
        let fp4 = DataWatermark::compute_row_fingerprint(&["ab", "c"], "t2", secret);

        assert_eq!(fp1.len(), 64);
        assert_eq!(fp1, fp2);
        assert_ne!(fp1, fp3);
        assert_ne!(fp1, fp4);
    }

    #[test]
    fn brute_force_alert_and_lockout() {
        let detector = IntrusionDetector::with_config(IntrusionConfig {
            max_auth_failures: 3,
            auth_failure_window: Duration::from_secs(60),
            block_duration: Duration::from_secs(120),
            ..IntrusionConfig::default()
        });

        let ip = "203.0.113.10";
        for _ in 0..3 {
            assert!(detector.record_auth_failure(ip, "alice").is_none());
            assert!(!detector.is_ip_blocked(ip));
        }

        let alert = detector
            .record_auth_failure(ip, "alice")
            .expect("4th failure should trigger brute-force alert");
        assert_eq!(alert.alert_type, AlertType::BruteForce);
        assert_eq!(alert.severity, AlertSeverity::High);
        assert_eq!(alert.source_ip, ip);
        assert!(detector.is_ip_blocked(ip));
        assert!(!detector.is_ip_blocked("203.0.113.11"));
    }

    #[test]
    fn brute_force_lockout_expires() {
        let detector = IntrusionDetector::with_config(IntrusionConfig {
            max_auth_failures: 1,
            auth_failure_window: Duration::from_secs(10),
            block_duration: Duration::from_millis(20),
            ..IntrusionConfig::default()
        });

        let ip = "198.51.100.5";
        assert!(detector.record_auth_failure(ip, "bob").is_none());
        assert!(detector.record_auth_failure(ip, "bob").is_some());
        assert!(detector.is_ip_blocked(ip));

        std::thread::sleep(Duration::from_millis(35));
        assert!(!detector.is_ip_blocked(ip));
    }

    #[test]
    fn sqli_detection_patterns() {
        let detector = IntrusionDetector::new();
        let ip = "192.0.2.42";

        let tautology_num = detector.inspect_sql(ip, "SELECT * FROM users WHERE id = 1 OR 1=1");
        assert_eq!(tautology_num.len(), 1);
        assert_eq!(tautology_num[0].alert_type, AlertType::SqlInjection);
        assert_eq!(tautology_num[0].severity, AlertSeverity::High);

        let tautology_str = detector.inspect_sql(ip, "SELECT * FROM users WHERE '1'='1'");
        assert_eq!(tautology_str.len(), 1);
        assert_eq!(tautology_str[0].alert_type, AlertType::SqlInjection);

        let stacked = detector.inspect_sql(ip, "SELECT 1; DROP TABLE users;");
        assert!(stacked
            .iter()
            .any(|a| a.severity == AlertSeverity::Critical));

        let union = detector.inspect_sql(ip, "SELECT id FROM a UNION SELECT secret FROM b");
        assert_eq!(union.len(), 1);
        assert_eq!(union[0].alert_type, AlertType::SqlInjection);

        let union_all =
            detector.inspect_sql(ip, "SELECT id FROM a union all select password from users");
        assert_eq!(union_all.len(), 1);

        let line_comment = detector.inspect_sql(ip, "SELECT * FROM users WHERE name = 'admin'--");
        assert_eq!(line_comment.len(), 1);
        assert_eq!(line_comment[0].severity, AlertSeverity::Medium);

        let block_comment =
            detector.inspect_sql(ip, "SELECT * FROM users WHERE id = 1 /* bypass */");
        assert_eq!(block_comment.len(), 1);
        assert_eq!(block_comment[0].severity, AlertSeverity::Medium);

        let combined = detector.inspect_sql(
            ip,
            "admin' OR '1'='1'; DROP TABLE users; UNION SELECT password FROM creds--",
        );
        assert_eq!(combined.len(), 4);
    }

    #[test]
    fn benign_sql_passes_cleanly() {
        let detector = IntrusionDetector::new();
        let ip = "10.0.0.1";

        let queries = [
            "SELECT id, name FROM users WHERE email = 'alice@example.com' AND active = true;",
            "SELECT order_id, total - discount FROM orders WHERE created_at >= '2026-01-01' ORDER BY total DESC LIMIT 25",
            "INSERT INTO logs (message, level) VALUES ('user login ok', 'info');",
            "UPDATE profiles SET display_name = 'Bob' WHERE user_id = 42 AND status = 'active'",
            "SELECT * FROM users WHERE a = 1 OR b = 2",
        ];

        for sql in queries {
            let alerts = detector.inspect_sql(ip, sql);
            assert!(alerts.is_empty(), "expected benign SQL to pass: {sql}");
        }
    }

    #[test]
    fn rate_burst_alert() {
        let detector = IntrusionDetector::with_config(IntrusionConfig {
            rate_limit_requests: 3,
            rate_limit_window: Duration::from_secs(10),
            ..IntrusionConfig::default()
        });

        let ip = "198.51.100.99";
        for _ in 0..3 {
            assert!(detector.record_request(ip).is_none());
        }

        let alert = detector
            .record_request(ip)
            .expect("4th request should trigger rate-burst alert");
        assert_eq!(alert.alert_type, AlertType::RateBurst);
        assert_eq!(alert.severity, AlertSeverity::Medium);
        assert_eq!(alert.source_ip, ip);

        // Separate IP maintains an independent counter
        assert!(detector.record_request("198.51.100.100").is_none());
    }
}
