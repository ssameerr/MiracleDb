//! Compliance Manager - Query hooks for security and audit
//!
//! Provides before/after query hooks for data masking and audit logging

use datafusion::error::Result;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{info, warn};

/// Compliance policy for data masking
#[derive(Clone, Debug)]
pub struct MaskingPolicy {
    /// Policy name
    pub name: String,
    /// Column to mask
    pub column: String,
    /// Table the column belongs to
    pub table: String,
    /// Masking function
    pub mask_type: MaskType,
    /// Roles that see unmasked data
    pub exempt_roles: Vec<String>,
}

/// Types of data masking
#[derive(Clone, Debug)]
pub enum MaskType {
    /// Full redaction (replace with ***)
    Full,
    /// Partial (e.g., ***-**-1234 for SSN)
    Partial {
        visible_chars: usize,
        from_end: bool,
    },
    /// Email masking (j***@example.com)
    Email,
    /// Hash the value
    Hash,
    /// Replace with NULL
    Nullify,
    /// Custom pattern
    Pattern(String),
}

/// Audit log entry
#[derive(Clone, Debug)]
pub struct AuditEntry {
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub user_id: Option<String>,
    pub query: String,
    pub query_type: QueryType,
    pub tables_accessed: Vec<String>,
    pub success: bool,
    pub execution_time_ms: Option<u64>,
    pub rows_affected: Option<u64>,
}

/// Type of query for audit purposes
#[derive(Clone, Debug)]
pub enum QueryType {
    Select,
    Insert,
    Update,
    Delete,
    DDL,
    Other,
}

/// Manages compliance features
pub struct ComplianceManager {
    /// Active masking policies
    masking_policies: RwLock<Vec<MaskingPolicy>>,
    /// Audit log buffer (would be persisted to Tantivy in production)
    audit_log: RwLock<Vec<AuditEntry>>,
    /// Current user context
    current_user: RwLock<Option<UserContext>>,
}

/// User context for access control
#[derive(Clone, Debug)]
pub struct UserContext {
    pub user_id: String,
    pub roles: Vec<String>,
    pub session_id: String,
}

impl ComplianceManager {
    pub fn new() -> Self {
        Self {
            masking_policies: RwLock::new(Vec::new()),
            audit_log: RwLock::new(Vec::new()),
            current_user: RwLock::new(None),
        }
    }

    /// Set the current user context
    pub async fn set_user_context(&self, context: UserContext) {
        let mut user = self.current_user.write().await;
        *user = Some(context);
    }

    /// Clear the current user context
    pub async fn clear_user_context(&self) {
        let mut user = self.current_user.write().await;
        *user = None;
    }

    /// Add a masking policy
    pub async fn add_masking_policy(&self, policy: MaskingPolicy) {
        let mut policies = self.masking_policies.write().await;
        policies.push(policy);
    }

    /// Remove a masking policy by name
    pub async fn remove_masking_policy(&self, name: &str) {
        let mut policies = self.masking_policies.write().await;
        policies.retain(|p| p.name != name);
    }

    /// Hook called before query execution
    pub async fn before_query(&self, sql: &str) -> Result<String> {
        let user = self.current_user.read().await;
        let policies = self.masking_policies.read().await;

        info!(
            "Before query hook - User: {:?}, Query: {}",
            user.as_ref().map(|u| &u.user_id),
            truncate_sql(sql, 100)
        );

        // Check access control - deny if user has no context for sensitive tables
        let tables = extract_tables(sql);
        for table in &tables {
            let table_policies: Vec<_> = policies.iter().filter(|p| &p.table == table).collect();
            if !table_policies.is_empty() && user.is_none() {
                warn!(
                    "Anonymous access denied to table with masking policies: {}",
                    table
                );
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "Access denied to table: {}",
                    table
                )));
            }
        }

        // Apply query rewriting for column masking
        let mut rewritten_sql = sql.to_string();

        for policy in policies.iter() {
            // Check if user is exempt
            let is_exempt = if let Some(ref ctx) = *user {
                policy.exempt_roles.iter().any(|r| ctx.roles.contains(r))
            } else {
                false
            };

            if !is_exempt && tables.contains(&policy.table) {
                // Rewrite column references to apply masking
                // Simple approach: wrap column in CASE expression
                let mask_expr = match &policy.mask_type {
                    MaskType::Full => "'***'".to_string(),
                    MaskType::Nullify => "NULL".to_string(),
                    MaskType::Partial {
                        visible_chars,
                        from_end,
                    } => {
                        if *from_end {
                            format!("CONCAT('***', RIGHT({}, {}))", policy.column, visible_chars)
                        } else {
                            format!("CONCAT(LEFT({}, {}), '***')", policy.column, visible_chars)
                        }
                    }
                    MaskType::Email => {
                        format!(
                            "CONCAT(LEFT({}, 1), '***', SUBSTR({}, INSTR({}, '@')))",
                            policy.column, policy.column, policy.column
                        )
                    }
                    _ => format!("'***'"), // Default fallback
                };

                // Replace column references with masked expression in the SELECT list only,
                // preserving FROM/WHERE/ORDER BY and producing valid SQL without wrapping parens around AS.
                let (updated_sql, applied) =
                    rewrite_select_column(&rewritten_sql, &policy.column, &mask_expr);
                if applied {
                    rewritten_sql = updated_sql;
                    info!("Applied masking to column {} in query", policy.column);
                }
            }
        }

        Ok(rewritten_sql)
    }

    /// Hook called after query execution
    pub async fn after_query(&self, sql: &str, success: bool) -> Result<()> {
        let user = self.current_user.read().await;

        let entry = AuditEntry {
            timestamp: chrono::Utc::now(),
            user_id: user.as_ref().map(|u| u.user_id.clone()),
            query: sql.to_string(),
            query_type: detect_query_type(sql),
            tables_accessed: extract_tables(sql),
            success,
            execution_time_ms: None, // Would be tracked separately
            rows_affected: None,
        };

        // Add to audit log
        let mut log = self.audit_log.write().await;
        log.push(entry);

        // Keep audit log bounded (in production would persist to storage)
        if log.len() > 10000 {
            log.drain(0..5000);
        }

        info!(
            "After query hook - Success: {}, Query: {}",
            success,
            truncate_sql(sql, 100)
        );

        Ok(())
    }

    /// Apply masking to a value based on policies
    pub async fn mask_value(&self, table: &str, column: &str, value: &str) -> String {
        let policies = self.masking_policies.read().await;
        let user = self.current_user.read().await;

        for policy in policies.iter() {
            if policy.table == table && policy.column == column {
                // Check if user is exempt
                if let Some(ref ctx) = *user {
                    if policy.exempt_roles.iter().any(|r| ctx.roles.contains(r)) {
                        return value.to_string();
                    }
                }

                return apply_mask(&policy.mask_type, value);
            }
        }

        value.to_string()
    }

    /// Get recent audit entries
    pub async fn get_audit_log(&self, limit: usize) -> Vec<AuditEntry> {
        let log = self.audit_log.read().await;
        log.iter().rev().take(limit).cloned().collect()
    }

    /// Get masking policies for a table
    pub async fn get_policies_for_table(&self, table: &str) -> Vec<MaskingPolicy> {
        let policies = self.masking_policies.read().await;
        policies
            .iter()
            .filter(|p| p.table == table)
            .cloned()
            .collect()
    }
}

impl Default for ComplianceManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Apply a mask to a value
fn apply_mask(mask_type: &MaskType, value: &str) -> String {
    match mask_type {
        MaskType::Full => "***".to_string(),
        MaskType::Partial {
            visible_chars,
            from_end,
        } => {
            let len = value.len();
            if len <= *visible_chars {
                return "***".to_string();
            }

            if *from_end {
                format!("***{}", &value[len - visible_chars..])
            } else {
                format!("{}***", &value[..*visible_chars])
            }
        }
        MaskType::Email => {
            if let Some(at_pos) = value.find('@') {
                let local = &value[..at_pos];
                let domain = &value[at_pos..];
                if local.len() > 1 {
                    format!("{}***{}", &local[..1], domain)
                } else {
                    format!("***{}", domain)
                }
            } else {
                "***".to_string()
            }
        }
        MaskType::Hash => {
            use sha2::{Digest, Sha256};
            let mut hasher = Sha256::new();
            hasher.update(value.as_bytes());
            format!("{:x}", hasher.finalize())[..16].to_string()
        }
        MaskType::Nullify => "NULL".to_string(),
        MaskType::Pattern(pattern) => pattern.clone(),
    }
}

/// Detect the type of SQL query
fn detect_query_type(sql: &str) -> QueryType {
    let sql_upper = sql.trim().to_uppercase();
    if sql_upper.starts_with("SELECT") {
        QueryType::Select
    } else if sql_upper.starts_with("INSERT") {
        QueryType::Insert
    } else if sql_upper.starts_with("UPDATE") {
        QueryType::Update
    } else if sql_upper.starts_with("DELETE") {
        QueryType::Delete
    } else if sql_upper.starts_with("CREATE")
        || sql_upper.starts_with("ALTER")
        || sql_upper.starts_with("DROP")
    {
        QueryType::DDL
    } else {
        QueryType::Other
    }
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// Find the byte offset of a top-level SQL keyword (outside quotes and parentheses)
/// starting from `start`.
fn find_top_level_keyword(sql: &str, keyword: &str, start: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let upper = sql.to_ascii_uppercase();
    let upper_bytes = upper.as_bytes();
    let kw_bytes = keyword.as_bytes();
    let kw_len = kw_bytes.len();

    let mut i = start;
    let mut depth: usize = 0;
    let mut in_single_quote = false;
    let mut in_double_quote = false;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single_quote {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single_quote = false;
            }
            i += 1;
            continue;
        }
        if in_double_quote {
            if b == b'"' {
                in_double_quote = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => {
                in_single_quote = true;
                i += 1;
                continue;
            }
            b'"' => {
                in_double_quote = true;
                i += 1;
                continue;
            }
            b'(' => {
                depth += 1;
                i += 1;
                continue;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
                continue;
            }
            _ => {}
        }

        if depth == 0 && i + kw_len <= upper_bytes.len() && &upper_bytes[i..i + kw_len] == kw_bytes
        {
            let before_ok = i == 0 || !is_ident_byte(bytes[i - 1]);
            let after_ok = i + kw_len == bytes.len() || !is_ident_byte(bytes[i + kw_len]);
            if before_ok && after_ok {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

/// Split a SELECT projection list by top-level commas (outside quotes and parentheses).
fn split_top_level_commas(list: &str) -> Vec<&str> {
    let bytes = list.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0;
    let mut i = 0;
    let mut depth: usize = 0;
    let mut in_single_quote = false;
    let mut in_double_quote = false;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single_quote {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single_quote = false;
            }
            i += 1;
            continue;
        }
        if in_double_quote {
            if b == b'"' {
                in_double_quote = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_single_quote = true,
            b'"' => in_double_quote = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                parts.push(&list[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    parts.push(&list[start..]);
    parts
}

fn matches_column_ref(expr: &str, column: &str) -> bool {
    let col_part = expr.rsplit('.').next().unwrap_or(expr);
    let unquoted = col_part.trim_matches(|c| c == '"' || c == '`');
    unquoted.eq_ignore_ascii_case(column)
}

/// Rewrite references to `column` in the top-level SELECT list (before FROM)
/// to `{mask_expr} AS {column}` (preserving any existing alias), without touching
/// `FROM`, `WHERE`, or other clauses.
fn rewrite_select_column(sql: &str, column: &str, mask_expr: &str) -> (String, bool) {
    let Some(select_pos) = find_top_level_keyword(sql, "SELECT", 0) else {
        return (sql.to_string(), false);
    };
    let mut list_start = select_pos + "SELECT".len();

    let bytes = sql.as_bytes();
    while list_start < bytes.len() && bytes[list_start].is_ascii_whitespace() {
        list_start += 1;
    }

    // Handle optional DISTINCT / ALL modifier immediately after SELECT
    let rest_upper = sql[list_start..].to_ascii_uppercase();
    for modifier in &["DISTINCT", "ALL"] {
        if rest_upper.starts_with(modifier) {
            let after_mod = list_start + modifier.len();
            if after_mod < bytes.len() && bytes[after_mod].is_ascii_whitespace() {
                list_start = after_mod;
                while list_start < bytes.len() && bytes[list_start].is_ascii_whitespace() {
                    list_start += 1;
                }
                break;
            }
        }
    }

    let Some(from_pos) = find_top_level_keyword(sql, "FROM", list_start) else {
        return (sql.to_string(), false);
    };

    let mut list_end = from_pos;
    while list_end > list_start && bytes[list_end - 1].is_ascii_whitespace() {
        list_end -= 1;
    }

    let select_list = &sql[list_start..list_end];
    let items = split_top_level_commas(select_list);
    let mut rewritten = false;
    let mut new_items = Vec::with_capacity(items.len());

    for item in items {
        let trimmed = item.trim();
        let tokens: Vec<&str> = trimmed.split_whitespace().collect();
        let replaced = if tokens.len() == 1 && matches_column_ref(tokens[0], column) {
            rewritten = true;
            format!("{} AS {}", mask_expr, column)
        } else if tokens.len() == 3
            && tokens[1].eq_ignore_ascii_case("AS")
            && matches_column_ref(tokens[0], column)
        {
            rewritten = true;
            format!("{} AS {}", mask_expr, tokens[2])
        } else {
            trimmed.to_string()
        };
        new_items.push(replaced);
    }

    if !rewritten {
        return (sql.to_string(), false);
    }

    let prefix = &sql[..list_start];
    let suffix = &sql[list_end..];
    (format!("{}{}{}", prefix, new_items.join(", "), suffix), true)
}

/// Extract table names from SQL (simplified)
pub(crate) fn extract_tables(sql: &str) -> Vec<String> {
    // Simplified extraction - in production would use SQL parser
    let mut tables = Vec::new();
    let bytes = sql.as_bytes();
    let sql_upper = sql.to_ascii_uppercase();

    for keyword in &["FROM", "JOIN", "INTO", "UPDATE", "TABLE"] {
        let kw_len = keyword.len();
        let mut search_from = 0;

        while let Some(rel_pos) = sql_upper[search_from..].find(keyword) {
            let pos = search_from + rel_pos;
            search_from = pos + kw_len;

            let before_ok = pos == 0 || !is_ident_byte(bytes[pos - 1]);
            let after_ok = pos + kw_len == bytes.len() || !is_ident_byte(bytes[pos + kw_len]);
            if !before_ok || !after_ok {
                continue;
            }

            let after = &sql[pos + kw_len..];
            let mut iter = after.split_whitespace();
            let mut next_tok = iter.next();

            if let Some(tok) = next_tok {
                if tok.eq_ignore_ascii_case("IF") {
                    if let Some(second) = iter.next() {
                        if second.eq_ignore_ascii_case("NOT") {
                            let _ = iter.next(); // EXISTS
                            next_tok = iter.next();
                        } else if second.eq_ignore_ascii_case("EXISTS") {
                            next_tok = iter.next();
                        }
                    }
                } else if tok.eq_ignore_ascii_case("ONLY") {
                    next_tok = iter.next();
                }
            }

            if let Some(raw_table) = next_tok {
                let table = raw_table
                    .split('(')
                    .next()
                    .unwrap_or(raw_table)
                    .trim_matches(|c| {
                        c == '(' || c == ')' || c == ';' || c == ',' || c == '"' || c == '`'
                    });
                if !table.is_empty()
                    && !["WHERE", "ON", "AND", "OR", "SET", "VALUES", "SELECT"]
                        .contains(&table.to_ascii_uppercase().as_str())
                    && !tables.iter().any(|t| t == table)
                {
                    tables.push(table.to_string());
                }
            }
        }
    }

    tables
}

/// Public helper to extract referenced table names from a SQL query
pub fn extract_tables_pub(sql: &str) -> Vec<String> {
    extract_tables(sql)
}

/// Truncate SQL for logging
fn truncate_sql(sql: &str, max_len: usize) -> String {
    if sql.len() <= max_len {
        sql.to_string()
    } else {
        format!("{}...", &sql[..max_len])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mask_full() {
        let result = apply_mask(&MaskType::Full, "secret");
        assert_eq!(result, "***");
    }

    #[test]
    fn test_mask_partial() {
        let result = apply_mask(
            &MaskType::Partial {
                visible_chars: 4,
                from_end: true,
            },
            "123-45-6789",
        );
        assert_eq!(result, "***6789");
    }

    #[test]
    fn test_mask_email() {
        let result = apply_mask(&MaskType::Email, "john.doe@example.com");
        assert_eq!(result, "j***@example.com");
    }

    #[test]
    fn test_detect_query_type() {
        assert!(matches!(
            detect_query_type("SELECT * FROM users"),
            QueryType::Select
        ));
        assert!(matches!(
            detect_query_type("INSERT INTO users VALUES (1)"),
            QueryType::Insert
        ));
        assert!(matches!(
            detect_query_type("UPDATE users SET name = 'x'"),
            QueryType::Update
        ));
    }

    #[tokio::test]
    async fn test_before_query_rewrite_select_only() {
        let mgr = ComplianceManager::new();
        mgr.add_masking_policy(MaskingPolicy {
            name: "mask_email".to_string(),
            column: "email".to_string(),
            table: "users".to_string(),
            mask_type: MaskType::Full,
            exempt_roles: vec!["admin".to_string()],
        })
        .await;
        mgr.set_user_context(UserContext {
            user_id: "u1".to_string(),
            roles: vec!["viewer".to_string()],
            session_id: "s1".to_string(),
        })
        .await;

        let simple = mgr.before_query("SELECT email FROM users").await.unwrap();
        assert_eq!(simple, "SELECT '***' AS email FROM users");

        let with_where = mgr
            .before_query("SELECT id, email FROM users WHERE email = 'alice@example.com'")
            .await
            .unwrap();
        assert_eq!(
            with_where,
            "SELECT id, '***' AS email FROM users WHERE email = 'alice@example.com'"
        );
    }

    #[test]
    fn test_extract_tables_pub() {
        assert_eq!(extract_tables_pub("SELECT email FROM users"), vec!["users"]);
        assert_eq!(
            extract_tables_pub("SELECT updated_at FROM users"),
            vec!["users"]
        );
        assert_eq!(
            extract_tables_pub("CREATE TABLE IF NOT EXISTS events (id INT)"),
            vec!["events"]
        );
        assert_eq!(
            extract_tables_pub("INSERT INTO orders(id, amount) VALUES (1, 10)"),
            vec!["orders"]
        );
    }
}
