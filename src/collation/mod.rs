//! Collation Module - String collation support

use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::HashMap;
use tokio::sync::RwLock;

/// Collation definition
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Collation {
    pub name: String,
    pub schema: String,
    pub provider: CollationProvider,
    pub locale: Option<String>,
    pub lc_collate: Option<String>,
    pub lc_ctype: Option<String>,
    pub deterministic: bool,
    pub version: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum CollationProvider {
    Libc,
    Icu,
    Default,
}

impl Collation {
    pub fn new(schema: &str, name: &str, provider: CollationProvider) -> Self {
        Self {
            name: name.to_string(),
            schema: schema.to_string(),
            provider,
            locale: None,
            lc_collate: None,
            lc_ctype: None,
            deterministic: true,
            version: None,
        }
    }

    pub fn with_locale(mut self, locale: &str) -> Self {
        self.locale = Some(locale.to_string());
        self
    }

    pub fn non_deterministic(mut self) -> Self {
        self.deterministic = false;
        self
    }

    pub fn full_name(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }

    /// Compare two strings using this collation
    pub fn compare(&self, a: &str, b: &str) -> std::cmp::Ordering {
        match &self.locale {
            Some(locale) if locale.contains("_ci") => {
                // Case-insensitive comparison
                a.to_lowercase().cmp(&b.to_lowercase())
            }
            Some(locale) if locale.contains("_ai") => {
                // Accent-insensitive (simplified)
                self.normalize(a).cmp(&self.normalize(b))
            }
            _ => {
                // Default comparison
                a.cmp(b)
            }
        }
    }

    fn normalize(&self, s: &str) -> String {
        // Simplified accent normalization
        s.chars()
            .map(|c| match c {
                'á' | 'à' | 'â' | 'ä' => 'a',
                'é' | 'è' | 'ê' | 'ë' => 'e',
                'í' | 'ì' | 'î' | 'ï' => 'i',
                'ó' | 'ò' | 'ô' | 'ö' => 'o',
                'ú' | 'ù' | 'û' | 'ü' => 'u',
                _ => c,
            })
            .collect()
    }

    /// Check equality using this collation
    pub fn equals(&self, a: &str, b: &str) -> bool {
        if self.deterministic {
            a == b
        } else {
            self.compare(a, b) == std::cmp::Ordering::Equal
        }
    }
}

/// Collation manager
pub struct CollationManager {
    collations: RwLock<HashMap<String, Collation>>,
}

impl CollationManager {
    pub fn new() -> Self {
        let manager = Self {
            collations: RwLock::new(HashMap::new()),
        };

        // Register built-in collations
        manager.register_builtins();
        manager
    }

    fn register_builtins(&self) {
        let builtins = vec![
            Collation::new("pg_catalog", "default", CollationProvider::Default),
            Collation::new("pg_catalog", "C", CollationProvider::Libc).with_locale("C"),
            Collation::new("pg_catalog", "POSIX", CollationProvider::Libc).with_locale("POSIX"),
            Collation::new("pg_catalog", "ucs_basic", CollationProvider::Libc).with_locale("C"),
            Collation::new("public", "en_US", CollationProvider::Icu).with_locale("en-US"),
            Collation::new("public", "en_US_ci", CollationProvider::Icu)
                .with_locale("en-US_ci")
                .non_deterministic(),
        ];

        let mut collations = self
            .collations
            .try_write()
            .expect("collations lock should be uncontended during builtin registration");
        for collation in builtins {
            collations.insert(collation.full_name(), collation);
        }
    }

    /// Create a collation
    pub async fn create(&self, collation: Collation) -> Result<(), String> {
        let mut collations = self.collations.write().await;
        let key = collation.full_name();

        if collations.contains_key(&key) {
            return Err(format!("Collation {} already exists", key));
        }

        collations.insert(key, collation);
        Ok(())
    }

    /// Drop a collation
    pub async fn drop(&self, schema: &str, name: &str) -> Result<(), String> {
        let mut collations = self.collations.write().await;
        let key = format!("{}.{}", schema, name);

        collations
            .remove(&key)
            .ok_or_else(|| format!("Collation {} not found", key))?;
        Ok(())
    }

    /// Get a collation
    pub async fn get(&self, schema: &str, name: &str) -> Option<Collation> {
        let collations = self.collations.read().await;
        let key = format!("{}.{}", schema, name);
        collations.get(&key).cloned()
    }

    /// Get collation by name (searches common schemas)
    pub async fn resolve(&self, name: &str) -> Option<Collation> {
        let collations = self.collations.read().await;

        // Try exact match first
        if let Some(collation) = collations.get(name) {
            return Some(collation.clone());
        }

        // Search in common schemas
        for schema in &["pg_catalog", "public"] {
            let key = format!("{}.{}", schema, name);
            if let Some(collation) = collations.get(&key) {
                return Some(collation.clone());
            }
        }

        None
    }

    /// List all collations
    pub async fn list(&self, schema: Option<&str>) -> Vec<Collation> {
        let collations = self.collations.read().await;
        collations
            .values()
            .filter(|c| schema.map(|s| c.schema == s).unwrap_or(true))
            .cloned()
            .collect()
    }

    /// Compare strings using specified collation
    pub async fn compare(&self, collation_name: &str, a: &str, b: &str) -> std::cmp::Ordering {
        if let Some(collation) = self.resolve(collation_name).await {
            collation.compare(a, b)
        } else {
            a.cmp(b)
        }
    }
}

impl Default for CollationManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Returns `(group_separator, decimal_separator)` for a BCP-47-like locale tag.
fn locale_separators(locale: &str) -> (char, char) {
    let norm = locale.trim().to_ascii_lowercase().replace('_', "-");
    let lang = norm.split('-').next().unwrap_or("en");
    match lang {
        "de" | "es" => ('.', ','),
        "fr" => (' ', ','),
        _ => (',', '.'),
    }
}

/// Format a floating-point number with locale-specific grouping and decimal separators.
///
/// Supported conventions:
/// - `en-US` / `en-GB` (and fallback): `1,234.56`
/// - `de-DE` / `es-ES`: `1.234,56`
/// - `fr-FR`: `1 234,56`
pub fn format_number(value: f64, locale: &str, decimals: usize) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value.is_sign_negative() {
            "-inf".to_string()
        } else {
            "inf".to_string()
        };
    }

    let (group_sep, decimal_sep) = locale_separators(locale);
    let formatted = format!("{:.*}", decimals, value.abs());
    let (int_part, frac_part) = match formatted.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (formatted.as_str(), None),
    };
    let has_nonzero = int_part.bytes().any(|b| b != b'0')
        || frac_part.is_some_and(|f| f.bytes().any(|b| b != b'0'));

    let mut out = String::with_capacity(formatted.len() + int_part.len() / 3 + 1);
    if value.is_sign_negative() && has_nonzero {
        out.push('-');
    }
    for (idx, b) in int_part.bytes().enumerate() {
        if idx > 0 && (int_part.len() - idx) % 3 == 0 {
            out.push(group_sep);
        }
        out.push(b as char);
    }
    if let Some(frac) = frac_part {
        if !frac.is_empty() {
            out.push(decimal_sep);
            out.push_str(frac);
        }
    }
    out
}

/// Format a monetary amount with currency symbol (or ISO code fallback) and locale separators.
///
/// Uses 0 decimal places for `JPY` and 2 decimal places for other currencies.
pub fn format_currency(amount: f64, currency: &str, locale: &str) -> String {
    let code = currency.trim().to_ascii_uppercase();
    let (prefix, decimals): (Cow<'_, str>, usize) = match code.as_str() {
        "USD" => ("$".into(), 2),
        "EUR" => ("€".into(), 2),
        "GBP" => ("£".into(), 2),
        "JPY" => ("¥".into(), 0),
        _ => (format!("{code} ").into(), 2),
    };

    let num = format_number(amount.abs(), locale, decimals);
    if amount.is_finite()
        && amount.is_sign_negative()
        && num.bytes().any(|b| b.is_ascii_digit() && b != b'0')
    {
        format!("-{prefix}{num}")
    } else if amount.is_infinite() && amount.is_sign_negative() {
        format!("-{prefix}inf")
    } else {
        format!("{prefix}{num}")
    }
}

/// Convert a Unix UTC timestamp (in seconds) to an RFC-3339 timestamp in a fixed UTC offset.
///
/// Validates `offset_minutes` is within `-14 * 60..=14 * 60` (`-840..=840`).
pub fn convert_timezone_offset(
    timestamp_utc_secs: i64,
    offset_minutes: i32,
) -> Result<String, String> {
    if !(-14 * 60..=14 * 60).contains(&offset_minutes) {
        return Err(format!(
            "Invalid timezone offset {offset_minutes} minutes: expected -840..=840"
        ));
    }

    let utc = DateTime::from_timestamp(timestamp_utc_secs, 0)
        .ok_or_else(|| format!("Timestamp {timestamp_utc_secs} is out of range"))?;
    let offset = FixedOffset::east_opt(offset_minutes * 60)
        .ok_or_else(|| format!("Invalid timezone offset {offset_minutes} minutes"))?;

    Ok(utc.with_timezone(&offset).to_rfc3339())
}

/// Localized database error message catalog.
pub struct ErrorCatalog;

impl ErrorCatalog {
    /// Translate a common database error code into the given locale.
    ///
    /// Matches locale language prefix (`en`, `es`, `fr`, `de`, `ja`, `zh`) and falls back to `en`.
    pub fn translate(code: &str, locale: &str) -> &'static str {
        let norm = locale.trim().to_ascii_lowercase().replace('_', "-");
        let lang = norm.split('-').next().unwrap_or("en");

        match code {
            "ERR_TABLE_NOT_FOUND" => match lang {
                "es" => "Tabla no encontrada",
                "fr" => "Table introuvable",
                "de" => "Tabelle nicht gefunden",
                "ja" => "テーブルが見つかりません",
                "zh" => "未找到表",
                _ => "Table not found",
            },
            "ERR_SYNTAX" => match lang {
                "es" => "Error de sintaxis",
                "fr" => "Erreur de syntaxe",
                "de" => "Syntaxfehler",
                "ja" => "構文エラー",
                "zh" => "语法错误",
                _ => "Syntax error",
            },
            "ERR_PERMISSION_DENIED" => match lang {
                "es" => "Permiso denegado",
                "fr" => "Autorisation refusée",
                "de" => "Zugriff verweigert",
                "ja" => "アクセスが拒否されました",
                "zh" => "权限被拒绝",
                _ => "Permission denied",
            },
            "ERR_TIMEOUT" => match lang {
                "es" => "Tiempo de espera agotado",
                "fr" => "Délai d'attente dépassé",
                "de" => "Zeitüberschreitung",
                "ja" => "タイムアウトしました",
                "zh" => "操作超时",
                _ => "Operation timed out",
            },
            "ERR_CONSTRAINT_VIOLATION" => match lang {
                "es" => "Violación de restricción",
                "fr" => "Violation de contrainte",
                "de" => "Constraint-Verletzung",
                "ja" => "制約違反",
                "zh" => "违反约束",
                _ => "Constraint violation",
            },
            _ => match lang {
                "es" => "Error desconocido",
                "fr" => "Erreur inconnue",
                "de" => "Unbekannter Fehler",
                "ja" => "不明なエラー",
                "zh" => "未知错误",
                _ => "Unknown error",
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering;

    #[tokio::test]
    async fn test_collation_manager_registers_builtins_and_compares() {
        let manager = CollationManager::new();

        for (schema, name) in [
            ("pg_catalog", "default"),
            ("pg_catalog", "C"),
            ("pg_catalog", "POSIX"),
            ("pg_catalog", "ucs_basic"),
            ("public", "en_US"),
            ("public", "en_US_ci"),
        ] {
            assert!(
                manager.get(schema, name).await.is_some(),
                "expected built-in collation {schema}.{name} to be registered"
            );
        }

        let all = manager.list(None).await;
        assert_eq!(all.len(), 6);
        assert_eq!(manager.list(Some("pg_catalog")).await.len(), 4);
        assert_eq!(manager.list(Some("public")).await.len(), 2);

        // Built-in case-insensitive comparison via resolve/compare and equals
        assert_eq!(
            manager.compare("en_US_ci", "Hello", "hello").await,
            Ordering::Equal
        );
        let en_us_ci = manager.resolve("en_US_ci").await.unwrap();
        assert!(!en_us_ci.deterministic);
        assert!(en_us_ci.equals("MiracleDB", "miracledb"));

        // Built-in deterministic C collation remains case-sensitive
        assert_eq!(manager.compare("C", "a", "B").await, Ordering::Greater);

        // Accent-insensitive comparison
        let en_us_ai = Collation::new("public", "en_US_ai", CollationProvider::Icu)
            .with_locale("en-US_ai")
            .non_deterministic();
        manager.create(en_us_ai).await.unwrap();
        assert_eq!(
            manager.compare("en_US_ai", "café", "cafe").await,
            Ordering::Equal
        );
        assert_eq!(
            manager.compare("en_US_ai", "naïve", "naive").await,
            Ordering::Equal
        );
        let ai = manager.resolve("en_US_ai").await.unwrap();
        assert!(ai.equals("résumé", "resume"));
    }

    #[test]
    fn test_format_number_locales_and_edge_cases() {
        assert_eq!(format_number(1234.56, "en-US", 2), "1,234.56");
        assert_eq!(format_number(1234.56, "en-GB", 2), "1,234.56");
        assert_eq!(format_number(1234.56, "de-DE", 2), "1.234,56");
        assert_eq!(format_number(1234.56, "es-ES", 2), "1.234,56");
        assert_eq!(format_number(1234.56, "fr-FR", 2), "1 234,56");

        // Underscore locale variant and large numbers
        assert_eq!(format_number(1234567.89, "de_DE", 2), "1.234.567,89");
        // Unknown locale falls back to en-style separators
        assert_eq!(format_number(1234.56, "xx-YY", 2), "1,234.56");

        // Negative values and zero decimals
        assert_eq!(format_number(-1234.56, "en-US", 2), "-1,234.56");
        assert_eq!(format_number(-1234.56, "de-DE", 2), "-1.234,56");
        assert_eq!(format_number(-1234.56, "fr-FR", 2), "-1 234,56");
        assert_eq!(format_number(1234.0, "en-US", 0), "1,234");
        assert_eq!(format_number(-0.0, "en-US", 2), "0.00");
        assert_eq!(format_number(-0.001, "en-US", 2), "0.00");
        assert_eq!(format_number(999.5, "fr-FR", 2), "999,50");

        // Non-finite floats
        assert_eq!(format_number(f64::NAN, "en-US", 2), "NaN");
        assert_eq!(format_number(f64::INFINITY, "en-US", 2), "inf");
        assert_eq!(format_number(f64::NEG_INFINITY, "en-US", 2), "-inf");
    }

    #[test]
    fn test_format_currency_symbols_jpy_and_fallbacks() {
        assert_eq!(format_currency(1234.56, "USD", "en-US"), "$1,234.56");
        assert_eq!(format_currency(1234.56, "eur", "de-DE"), "€1.234,56");
        assert_eq!(format_currency(1234.5, "GBP", "en-GB"), "£1,234.50");
        assert_eq!(format_currency(1234.56, "EUR", "fr-FR"), "€1 234,56");

        // JPY uses 0 decimals
        assert_eq!(format_currency(1234.0, "JPY", "en-US"), "¥1,234");
        assert_eq!(format_currency(1235.6, "jpy", "de-DE"), "¥1.236");
        assert_eq!(format_currency(-1234.0, "JPY", "en-US"), "-¥1,234");

        // Fallback to ISO code + space
        assert_eq!(format_currency(99.5, "cad", "en-US"), "CAD 99.50");
        assert_eq!(format_currency(-42.1, "CHF", "de-DE"), "-CHF 42,10");

        // Negative zero and non-finite
        assert_eq!(format_currency(-12.34, "USD", "en-US"), "-$12.34");
        assert_eq!(format_currency(-0.0, "USD", "en-US"), "$0.00");
        assert_eq!(format_currency(f64::NAN, "USD", "en-US"), "$NaN");
        assert_eq!(format_currency(f64::NEG_INFINITY, "USD", "en-US"), "-$inf");
    }

    #[test]
    fn test_convert_timezone_offset_valid_and_invalid() {
        assert_eq!(
            convert_timezone_offset(0, 0).unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
        assert_eq!(
            convert_timezone_offset(0, 330).unwrap(),
            "1970-01-01T05:30:00+05:30"
        );
        assert_eq!(
            convert_timezone_offset(0, -300).unwrap(),
            "1969-12-31T19:00:00-05:00"
        );
        // Boundary offsets
        assert_eq!(
            convert_timezone_offset(0, 14 * 60).unwrap(),
            "1970-01-01T14:00:00+14:00"
        );
        assert_eq!(
            convert_timezone_offset(0, -14 * 60).unwrap(),
            "1969-12-31T10:00:00-14:00"
        );

        // Invalid offsets
        assert!(convert_timezone_offset(0, 14 * 60 + 1).is_err());
        assert!(convert_timezone_offset(0, -14 * 60 - 1).is_err());
        assert!(convert_timezone_offset(0, 2000).is_err());

        // Out-of-range timestamp
        assert!(convert_timezone_offset(i64::MAX, 0).is_err());
    }

    #[test]
    fn test_error_catalog_all_codes_locales_and_fallback() {
        let codes = [
            "ERR_TABLE_NOT_FOUND",
            "ERR_SYNTAX",
            "ERR_PERMISSION_DENIED",
            "ERR_TIMEOUT",
            "ERR_CONSTRAINT_VIOLATION",
        ];

        for code in codes {
            let en = ErrorCatalog::translate(code, "en");
            assert!(!en.is_empty());
            // Regional prefix matches base language
            assert_eq!(ErrorCatalog::translate(code, "en-US"), en);
            assert_eq!(ErrorCatalog::translate(code, "en_GB"), en);

            // Unsupported locales fall back to en
            assert_eq!(ErrorCatalog::translate(code, "pt-BR"), en);
            assert_eq!(ErrorCatalog::translate(code, ""), en);
            assert_eq!(ErrorCatalog::translate(code, "unknown"), en);

            // All non-English locales return distinct localized strings
            for loc in ["es-ES", "fr-FR", "de-DE", "ja-JP", "zh-CN"] {
                let translated = ErrorCatalog::translate(code, loc);
                assert!(!translated.is_empty());
                assert_ne!(translated, en, "expected {loc} translation for {code}");
            }
        }

        // Spot-check specific translations
        assert_eq!(
            ErrorCatalog::translate("ERR_TABLE_NOT_FOUND", "es-MX"),
            "Tabla no encontrada"
        );
        assert_eq!(
            ErrorCatalog::translate("ERR_SYNTAX", "fr"),
            "Erreur de syntaxe"
        );
        assert_eq!(
            ErrorCatalog::translate("ERR_PERMISSION_DENIED", "de-AT"),
            "Zugriff verweigert"
        );
        assert_eq!(
            ErrorCatalog::translate("ERR_TIMEOUT", "ja"),
            "タイムアウトしました"
        );
        assert_eq!(
            ErrorCatalog::translate("ERR_CONSTRAINT_VIOLATION", "zh_TW"),
            "违反约束"
        );

        // Unknown error code fallback
        assert_eq!(ErrorCatalog::translate("ERR_OTHER", "en"), "Unknown error");
        assert_eq!(
            ErrorCatalog::translate("ERR_OTHER", "it-IT"),
            "Unknown error"
        );
        assert_eq!(
            ErrorCatalog::translate("ERR_OTHER", "fr-FR"),
            "Erreur inconnue"
        );
    }
}
