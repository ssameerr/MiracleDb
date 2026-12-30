//! PostgreSQL compatibility layer for SET / SHOW / DISCARD and other
//! client-handshake statements that PostgreSQL drivers send on connect.
//!
//! These are intercepted *before* hitting DataFusion, which doesn't understand
//! PostgreSQL-specific session commands.

use std::collections::HashMap;
use std::sync::Arc;

use pgwire::api::results::{DataRowEncoder, FieldFormat, FieldInfo, QueryResponse, Response, Tag};
use pgwire::error::PgWireResult;

/// Session variables set by the client (e.g., SET client_encoding = 'UTF8').
/// These are stored per-connection and returned by SHOW commands.
#[derive(Clone)]
pub struct SessionVars {
    vars: HashMap<String, String>,
}

impl SessionVars {
    pub fn new() -> Self {
        let mut vars = HashMap::new();
        // Defaults that PostgreSQL clients expect
        vars.insert("server_version".into(), "16.0 (MiracleDB)".into());
        vars.insert("server_encoding".into(), "UTF8".into());
        vars.insert("client_encoding".into(), "UTF8".into());
        vars.insert("client_min_messages".into(), "notice".into());
        vars.insert("standard_conforming_strings".into(), "on".into());
        vars.insert("timezone".into(), "UTC".into());
        vars.insert("datestyle".into(), "ISO, MDY".into());
        vars.insert("intervalstyle".into(), "postgres".into());
        vars.insert("integer_datetimes".into(), "on".into());
        vars.insert("is_superuser".into(), "on".into());
        vars.insert("search_path".into(), "\"$user\", public".into());
        vars.insert(
            "default_transaction_isolation".into(),
            "read committed".into(),
        );
        vars.insert("transaction_isolation".into(), "read committed".into());
        vars.insert("extra_float_digits".into(), "3".into());
        vars.insert("application_name".into(), "".into());
        Self { vars }
    }

    pub fn set(&mut self, key: &str, value: &str) {
        self.vars.insert(key.to_lowercase(), value.to_string());
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.vars.get(&key.to_lowercase()).map(|s| s.as_str())
    }
}

/// Result of trying to intercept a SQL statement.
pub enum InterceptResult {
    /// The statement was handled — return this Response to the client.
    Handled(Response),
    /// Not a compatibility statement — pass through to the engine.
    PassThrough,
}

/// Try to handle a SQL statement as a PostgreSQL compatibility command.
///
/// Returns `InterceptResult::Handled` for SET, SHOW, DISCARD, RESET,
/// DEALLOCATE, BEGIN/COMMIT/ROLLBACK (lightweight), and a few others.
/// Returns `InterceptResult::PassThrough` for everything else.
pub fn try_intercept(sql: &str, session: &mut SessionVars) -> PgWireResult<InterceptResult> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_uppercase();

    // SET key = value | SET key TO value
    if upper.starts_with("SET ") {
        return handle_set(trimmed, session);
    }

    // SHOW key
    if upper.starts_with("SHOW ") {
        return handle_show(trimmed, session);
    }

    // RESET key | RESET ALL
    if upper.starts_with("RESET ") {
        // Treat as no-op — session vars stay at defaults
        return Ok(InterceptResult::Handled(Response::Execution(Tag::new(
            "RESET",
        ))));
    }

    // DISCARD ALL
    if upper == "DISCARD ALL" || upper == "DISCARD" {
        return Ok(InterceptResult::Handled(Response::Execution(Tag::new(
            "DISCARD ALL",
        ))));
    }

    // DEALLOCATE ALL | DEALLOCATE name
    if upper.starts_with("DEALLOCATE") {
        return Ok(InterceptResult::Handled(Response::Execution(Tag::new(
            "DEALLOCATE",
        ))));
    }

    // CLOSE name (cursor close from JDBC)
    if upper.starts_with("CLOSE ") {
        return Ok(InterceptResult::Handled(Response::Execution(Tag::new(
            "CLOSE",
        ))));
    }

    // LISTEN / UNLISTEN (notifications — no-op for now)
    if upper.starts_with("LISTEN ") || upper.starts_with("UNLISTEN ") {
        let tag = if upper.starts_with("LISTEN") {
            "LISTEN"
        } else {
            "UNLISTEN"
        };
        return Ok(InterceptResult::Handled(Response::Execution(Tag::new(tag))));
    }

    Ok(InterceptResult::PassThrough)
}

fn handle_set(sql: &str, session: &mut SessionVars) -> PgWireResult<InterceptResult> {
    // Parse: SET [SESSION|LOCAL] key = value | SET key TO value
    let rest = sql[3..].trim();

    // Skip SESSION/LOCAL prefix
    let rest = if rest.to_uppercase().starts_with("SESSION ") {
        rest[8..].trim()
    } else if rest.to_uppercase().starts_with("LOCAL ") {
        rest[6..].trim()
    } else {
        rest
    };

    // Split on '=' or ' TO '
    let (key, value) = if let Some(eq_pos) = rest.find('=') {
        (rest[..eq_pos].trim(), rest[eq_pos + 1..].trim())
    } else if let Some(to_pos) = rest.to_uppercase().find(" TO ") {
        (rest[..to_pos].trim(), rest[to_pos + 4..].trim())
    } else {
        // Malformed SET — just accept it
        return Ok(InterceptResult::Handled(Response::Execution(Tag::new(
            "SET",
        ))));
    };

    // Strip quotes from value
    let value = value.trim_matches('\'').trim_matches('"').to_string();

    session.set(key, &value);
    Ok(InterceptResult::Handled(Response::Execution(Tag::new(
        "SET",
    ))))
}

fn handle_show(sql: &str, session: &mut SessionVars) -> PgWireResult<InterceptResult> {
    let key = sql[4..].trim().trim_end_matches(';').trim().to_lowercase();

    // Special: SHOW ALL → return pg_settings-style table
    if key == "all" {
        // Return a simple "not supported" tag — most clients don't need SHOW ALL
        return Ok(InterceptResult::Handled(Response::Execution(Tag::new(
            "SHOW",
        ))));
    }

    // Map SHOW transaction_isolation → SHOW default_transaction_isolation
    let lookup_key = if key == "transaction_isolation" || key == "transaction isolation level" {
        "default_transaction_isolation"
    } else {
        &key
    };

    let value = session.get(lookup_key).unwrap_or("on").to_string();

    // Build a single-row, single-column response
    let col_name = key.clone();
    let field = FieldInfo::new(
        col_name,
        None,
        None,
        pgwire::api::Type::TEXT,
        FieldFormat::Text,
    );
    let fields = Arc::new(vec![field]);

    let mut encoder = pgwire::api::results::DataRowEncoder::new(fields.clone());
    encoder
        .encode_field(&Some(value.as_str()))
        .map_err(|e| pgwire::error::PgWireError::ApiError(Box::new(e)))?;
    let row = encoder.take_row();

    let row_stream = futures::stream::iter(vec![Ok(row)]);
    Ok(InterceptResult::Handled(Response::Query(
        QueryResponse::new(fields, row_stream),
    )))
}

// ─── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_set_intercepted() {
        let mut session = SessionVars::new();
        let result = try_intercept("SET client_encoding = 'UTF8'", &mut session).unwrap();
        assert!(matches!(result, InterceptResult::Handled(_)));
        assert_eq!(session.get("client_encoding"), Some("UTF8"));
    }

    #[test]
    fn test_set_to_syntax() {
        let mut session = SessionVars::new();
        let result = try_intercept("SET extra_float_digits TO 3", &mut session).unwrap();
        assert!(matches!(result, InterceptResult::Handled(_)));
        assert_eq!(session.get("extra_float_digits"), Some("3"));
    }

    #[test]
    fn test_set_session_prefix() {
        let mut session = SessionVars::new();
        let result =
            try_intercept("SET SESSION timezone = 'America/New_York'", &mut session).unwrap();
        assert!(matches!(result, InterceptResult::Handled(_)));
        assert_eq!(session.get("timezone"), Some("America/New_York"));
    }

    #[test]
    fn test_show_returns_value() {
        let mut session = SessionVars::new();
        let result = try_intercept("SHOW server_version", &mut session).unwrap();
        match result {
            InterceptResult::Handled(Response::Query(_)) => {} // good
            _ => panic!("SHOW should return a query response"),
        }
    }

    #[test]
    fn test_discard_all() {
        let mut session = SessionVars::new();
        let result = try_intercept("DISCARD ALL", &mut session).unwrap();
        assert!(matches!(result, InterceptResult::Handled(_)));
    }

    #[test]
    fn test_reset() {
        let mut session = SessionVars::new();
        let result = try_intercept("RESET client_encoding", &mut session).unwrap();
        assert!(matches!(result, InterceptResult::Handled(_)));
    }

    #[test]
    fn test_deallocate() {
        let mut session = SessionVars::new();
        let result = try_intercept("DEALLOCATE ALL", &mut session).unwrap();
        assert!(matches!(result, InterceptResult::Handled(_)));
    }

    #[test]
    fn test_close_cursor() {
        let mut session = SessionVars::new();
        let result = try_intercept("CLOSE my_cursor", &mut session).unwrap();
        assert!(matches!(result, InterceptResult::Handled(_)));
    }

    #[test]
    fn test_listen_unlisten() {
        let mut session = SessionVars::new();
        assert!(matches!(
            try_intercept("LISTEN my_channel", &mut session).unwrap(),
            InterceptResult::Handled(_)
        ));
        assert!(matches!(
            try_intercept("UNLISTEN *", &mut session).unwrap(),
            InterceptResult::Handled(_)
        ));
    }

    #[test]
    fn test_select_passthrough() {
        let mut session = SessionVars::new();
        let result = try_intercept("SELECT 1", &mut session).unwrap();
        assert!(matches!(result, InterceptResult::PassThrough));
    }

    #[test]
    fn test_create_table_passthrough() {
        let mut session = SessionVars::new();
        let result = try_intercept("CREATE TABLE foo (id INT)", &mut session).unwrap();
        assert!(matches!(result, InterceptResult::PassThrough));
    }
}
