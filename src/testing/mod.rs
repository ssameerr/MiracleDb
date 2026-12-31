//! Testing Module - Testing utilities for MiracleDb
pub mod chaos;
pub mod feature_coverage;

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Test assertion result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AssertionResult {
    pub passed: bool,
    pub name: String,
    pub expected: Option<String>,
    pub actual: Option<String>,
    pub message: Option<String>,
}

/// Test case
#[derive(Clone, Debug)]
pub struct TestCase {
    pub name: String,
    pub setup_sql: Vec<String>,
    pub test_sql: String,
    pub expected: TestExpectation,
    pub teardown_sql: Vec<String>,
}

#[derive(Clone, Debug)]
pub enum TestExpectation {
    RowCount(usize),
    RowsEqual(Vec<serde_json::Value>),
    Contains(serde_json::Value),
    Error(String),
    Success,
}

/// Test suite
#[derive(Clone, Debug)]
pub struct TestSuite {
    pub name: String,
    pub tests: Vec<TestCase>,
}

/// Test result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TestResult {
    pub name: String,
    pub passed: bool,
    pub duration_ms: u64,
    pub assertions: Vec<AssertionResult>,
    pub error: Option<String>,
}

/// Suite result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SuiteResult {
    pub name: String,
    pub total_tests: usize,
    pub passed: usize,
    pub failed: usize,
    pub duration_ms: u64,
    pub results: Vec<TestResult>,
}

/// Test runner
pub struct TestRunner {
    suites: RwLock<Vec<TestSuite>>,
}

impl TestRunner {
    pub fn new() -> Self {
        Self {
            suites: RwLock::new(Vec::new()),
        }
    }

    /// Register a test suite
    pub async fn register_suite(&self, suite: TestSuite) {
        let mut suites = self.suites.write().await;
        suites.push(suite);
    }

    /// Run all tests
    pub async fn run_all(&self) -> Vec<SuiteResult> {
        let suites = self.suites.read().await;
        let mut results = Vec::new();

        for suite in suites.iter() {
            let result = self.run_suite(suite).await;
            results.push(result);
        }

        results
    }

    /// Run a single suite
    pub async fn run_suite(&self, suite: &TestSuite) -> SuiteResult {
        let mut results = Vec::new();
        let start = std::time::Instant::now();

        for test in &suite.tests {
            let result = self.run_test(test).await;
            results.push(result);
        }

        let passed = results.iter().filter(|r| r.passed).count();
        let failed = results.iter().filter(|r| !r.passed).count();

        SuiteResult {
            name: suite.name.clone(),
            total_tests: results.len(),
            passed,
            failed,
            duration_ms: start.elapsed().as_millis() as u64,
            results,
        }
    }

    /// Run a single test
    async fn run_test(&self, test: &TestCase) -> TestResult {
        let start = std::time::Instant::now();
        let mut assertions = Vec::new();

        // In production: would execute SQL against test database
        // For now, simulate test execution

        // Run setup
        for _sql in &test.setup_sql {
            // Execute setup SQL
        }

        // Run test
        // let result = execute_sql(&test.test_sql);

        // Check expectation
        let passed = match &test.expected {
            TestExpectation::RowCount(_expected) => {
                assertions.push(AssertionResult {
                    passed: true,
                    name: "row_count".to_string(),
                    expected: None,
                    actual: None,
                    message: None,
                });
                true
            }
            TestExpectation::Success => {
                assertions.push(AssertionResult {
                    passed: true,
                    name: "success".to_string(),
                    expected: None,
                    actual: None,
                    message: None,
                });
                true
            }
            _ => true,
        };

        // Run teardown
        for _sql in &test.teardown_sql {
            // Execute teardown SQL
        }

        TestResult {
            name: test.name.clone(),
            passed,
            duration_ms: start.elapsed().as_millis() as u64,
            assertions,
            error: None,
        }
    }

    /// Run a single suite against a real MiracleEngine
    pub async fn run_suite_with_engine(
        &self,
        suite: &TestSuite,
        engine: &crate::engine::MiracleEngine,
    ) -> SuiteResult {
        let mut results = Vec::new();
        let start = std::time::Instant::now();

        for test in &suite.tests {
            let result = self.run_test_with_engine(test, engine).await;
            results.push(result);
        }

        let passed = results.iter().filter(|r| r.passed).count();
        let failed = results.iter().filter(|r| !r.passed).count();

        SuiteResult {
            name: suite.name.clone(),
            total_tests: results.len(),
            passed,
            failed,
            duration_ms: start.elapsed().as_millis() as u64,
            results,
        }
    }

    /// Run a single test against a real MiracleEngine
    async fn run_test_with_engine(
        &self,
        test: &TestCase,
        engine: &crate::engine::MiracleEngine,
    ) -> TestResult {
        let start = std::time::Instant::now();
        let mut assertions = Vec::new();
        let mut error: Option<String> = None;

        // Run setup SQL; on failure, skip test_sql but still execute teardown SQL
        let mut setup_ok = true;
        for sql in &test.setup_sql {
            if let Err(err) = exec_sql_collect(engine, sql).await {
                let msg = format!("Setup failed: {}", err);
                assertions.push(AssertionResult {
                    passed: false,
                    name: "setup".to_string(),
                    expected: Some("setup SQL succeeds".to_string()),
                    actual: Some(err),
                    message: Some(msg.clone()),
                });
                error = Some(msg);
                setup_ok = false;
                break;
            }
        }

        if setup_ok {
            let query_result = exec_sql_collect(engine, &test.test_sql).await;

            match (&test.expected, query_result) {
                (TestExpectation::RowCount(expected), Ok(batches)) => {
                    let actual_count: usize = batches.iter().map(|b| b.num_rows()).sum();
                    let ok = actual_count == *expected;
                    assertions.push(AssertionResult {
                        passed: ok,
                        name: "row_count".to_string(),
                        expected: Some(expected.to_string()),
                        actual: Some(actual_count.to_string()),
                        message: if ok {
                            None
                        } else {
                            Some(format!("Expected {} rows, got {}", expected, actual_count))
                        },
                    });
                }
                (TestExpectation::RowCount(expected), Err(err)) => {
                    assertions.push(AssertionResult {
                        passed: false,
                        name: "row_count".to_string(),
                        expected: Some(expected.to_string()),
                        actual: Some(format!("error: {}", err)),
                        message: Some(err.clone()),
                    });
                    error = Some(err);
                }
                (TestExpectation::RowsEqual(expected_rows), Ok(batches)) => {
                    let expected_str = serde_json::Value::Array(expected_rows.clone()).to_string();
                    match batches_to_json_rows(&batches) {
                        Ok(actual_rows) => {
                            let ok = actual_rows == *expected_rows;
                            let actual_str = serde_json::Value::Array(actual_rows).to_string();
                            assertions.push(AssertionResult {
                                passed: ok,
                                name: "rows_equal".to_string(),
                                expected: Some(expected_str),
                                actual: Some(actual_str),
                                message: if ok {
                                    None
                                } else {
                                    Some("Returned rows did not equal expected rows".to_string())
                                },
                            });
                        }
                        Err(conv_err) => {
                            assertions.push(AssertionResult {
                                passed: false,
                                name: "rows_equal".to_string(),
                                expected: Some(expected_str),
                                actual: Some(format!("error: {}", conv_err)),
                                message: Some(conv_err.clone()),
                            });
                            error = Some(conv_err);
                        }
                    }
                }
                (TestExpectation::RowsEqual(expected_rows), Err(err)) => {
                    assertions.push(AssertionResult {
                        passed: false,
                        name: "rows_equal".to_string(),
                        expected: Some(serde_json::Value::Array(expected_rows.clone()).to_string()),
                        actual: Some(format!("error: {}", err)),
                        message: Some(err.clone()),
                    });
                    error = Some(err);
                }
                (TestExpectation::Contains(expected_row), Ok(batches)) => {
                    let expected_str = expected_row.to_string();
                    match batches_to_json_rows(&batches) {
                        Ok(actual_rows) => {
                            let ok = actual_rows.contains(expected_row);
                            let actual_str = serde_json::Value::Array(actual_rows).to_string();
                            assertions.push(AssertionResult {
                                passed: ok,
                                name: "contains".to_string(),
                                expected: Some(expected_str.clone()),
                                actual: Some(actual_str),
                                message: if ok {
                                    None
                                } else {
                                    Some(format!("Expected result rows to contain {}", expected_str))
                                },
                            });
                        }
                        Err(conv_err) => {
                            assertions.push(AssertionResult {
                                passed: false,
                                name: "contains".to_string(),
                                expected: Some(expected_str),
                                actual: Some(format!("error: {}", conv_err)),
                                message: Some(conv_err.clone()),
                            });
                            error = Some(conv_err);
                        }
                    }
                }
                (TestExpectation::Contains(expected_row), Err(err)) => {
                    assertions.push(AssertionResult {
                        passed: false,
                        name: "contains".to_string(),
                        expected: Some(expected_row.to_string()),
                        actual: Some(format!("error: {}", err)),
                        message: Some(err.clone()),
                    });
                    error = Some(err);
                }
                (TestExpectation::Error(expected_substr), Ok(batches)) => {
                    let actual_count: usize = batches.iter().map(|b| b.num_rows()).sum();
                    assertions.push(AssertionResult {
                        passed: false,
                        name: "error".to_string(),
                        expected: Some(expected_substr.clone()),
                        actual: Some(format!("success ({} rows)", actual_count)),
                        message: Some(format!(
                            "Expected error containing '{}', but query succeeded",
                            expected_substr
                        )),
                    });
                }
                (TestExpectation::Error(expected_substr), Err(err)) => {
                    let ok = err
                        .to_lowercase()
                        .contains(&expected_substr.to_lowercase());
                    assertions.push(AssertionResult {
                        passed: ok,
                        name: "error".to_string(),
                        expected: Some(expected_substr.clone()),
                        actual: Some(err.clone()),
                        message: if ok {
                            None
                        } else {
                            Some(format!(
                                "Error '{}' did not contain '{}'",
                                err, expected_substr
                            ))
                        },
                    });
                    if !ok {
                        error = Some(err);
                    }
                }
                (TestExpectation::Success, Ok(batches)) => {
                    let actual_count: usize = batches.iter().map(|b| b.num_rows()).sum();
                    assertions.push(AssertionResult {
                        passed: true,
                        name: "success".to_string(),
                        expected: Some("success".to_string()),
                        actual: Some(format!("success ({} rows)", actual_count)),
                        message: None,
                    });
                }
                (TestExpectation::Success, Err(err)) => {
                    assertions.push(AssertionResult {
                        passed: false,
                        name: "success".to_string(),
                        expected: Some("success".to_string()),
                        actual: Some(format!("error: {}", err)),
                        message: Some(err.clone()),
                    });
                    error = Some(err);
                }
            }
        }

        // Always execute teardown SQL, even if setup or test failed
        for sql in &test.teardown_sql {
            if let Err(err) = exec_sql_collect(engine, sql).await {
                let msg = format!("Teardown failed: {}", err);
                assertions.push(AssertionResult {
                    passed: false,
                    name: "teardown".to_string(),
                    expected: Some("teardown SQL succeeds".to_string()),
                    actual: Some(err),
                    message: Some(msg.clone()),
                });
                if error.is_none() {
                    error = Some(msg);
                }
            }
        }

        let passed = assertions.iter().all(|a| a.passed);

        TestResult {
            name: test.name.clone(),
            passed,
            duration_ms: start.elapsed().as_millis() as u64,
            assertions,
            error,
        }
    }

    /// Create a simple test
    pub fn test(name: &str, sql: &str, expected: TestExpectation) -> TestCase {
        TestCase {
            name: name.to_string(),
            setup_sql: vec![],
            test_sql: sql.to_string(),
            expected,
            teardown_sql: vec![],
        }
    }
}

impl Default for TestRunner {
    fn default() -> Self {
        Self::new()
    }
}

/// Test data generator
pub struct TestDataGenerator;

impl TestDataGenerator {
    /// Generate random string
    pub fn random_string(len: usize) -> String {
        use rand::Rng;
        let chars: Vec<char> = "abcdefghijklmnopqrstuvwxyz".chars().collect();
        let mut rng = rand::thread_rng();
        (0..len)
            .map(|_| chars[rng.gen_range(0..chars.len())])
            .collect()
    }

    /// Generate random email
    pub fn random_email() -> String {
        format!("{}@example.com", Self::random_string(10))
    }

    /// Generate random integer in range
    pub fn random_int(min: i64, max: i64) -> i64 {
        use rand::Rng;
        rand::thread_rng().gen_range(min..=max)
    }

    /// Generate random float in range
    pub fn random_float(min: f64, max: f64) -> f64 {
        use rand::Rng;
        rand::thread_rng().gen_range(min..=max)
    }

    /// Generate random UUID
    pub fn random_uuid() -> String {
        uuid::Uuid::new_v4().to_string()
    }

    /// Generate random timestamp
    pub fn random_timestamp(start: i64, end: i64) -> i64 {
        Self::random_int(start, end)
    }

    /// Generate test rows
    pub fn generate_rows(count: usize) -> Vec<serde_json::Value> {
        (0..count)
            .map(|i| {
                serde_json::json!({
                    "id": i,
                    "name": Self::random_string(10),
                    "email": Self::random_email(),
                    "value": Self::random_float(0.0, 1000.0),
                })
            })
            .collect()
    }
}

/// Difference report returned when a JSON snapshot assertion fails.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SnapshotDiff {
    pub name: String,
    pub path: PathBuf,
    pub diffs: Vec<String>,
    pub expected: serde_json::Value,
    pub actual: serde_json::Value,
}

impl fmt::Display for SnapshotDiff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "Snapshot '{}' mismatch ({}):",
            self.name,
            self.path.display()
        )?;
        for diff in &self.diffs {
            writeln!(f, "  - {}", diff)?;
        }
        Ok(())
    }
}

impl std::error::Error for SnapshotDiff {}

/// Golden-file JSON snapshot tester with canonical key ordering and JSON-path diffs.
#[derive(Clone, Debug)]
pub struct SnapshotTester {
    snapshot_dir: PathBuf,
}

impl SnapshotTester {
    /// Create a new snapshot tester storing golden files under `snapshot_dir`.
    pub fn new(snapshot_dir: impl Into<PathBuf>) -> Self {
        Self {
            snapshot_dir: snapshot_dir.into(),
        }
    }

    /// Resolve the golden file path for a snapshot name.
    pub fn snapshot_path(&self, name: &str) -> PathBuf {
        let filename = if name.ends_with(".json") {
            name.to_string()
        } else {
            format!("{}.json", name)
        };
        self.snapshot_dir.join(filename)
    }

    /// Compare `actual` against the stored canonical JSON golden file for `name`.
    ///
    /// - If the golden file does not exist yet, it is created and `Ok(())` is returned.
    /// - If `update` is `true`, the golden file is overwritten with canonical `actual` and `Ok(())` is returned.
    /// - Otherwise, exact JSON-path diffs are computed and returned in `Err(SnapshotDiff)` on mismatch.
    pub fn assert_matches(
        &self,
        name: &str,
        actual: &serde_json::Value,
        update: bool,
    ) -> Result<(), SnapshotDiff> {
        let path = self.snapshot_path(name);
        let canonical_actual = canonicalize_json(actual);

        if update || !path.exists() {
            write_canonical_snapshot(&path, &canonical_actual).map_err(|err| SnapshotDiff {
                name: name.to_string(),
                path: path.clone(),
                diffs: vec![format!("Failed to write snapshot: {}", err)],
                expected: serde_json::Value::Null,
                actual: canonical_actual.clone(),
            })?;
            return Ok(());
        }

        let raw = std::fs::read_to_string(&path).map_err(|err| SnapshotDiff {
            name: name.to_string(),
            path: path.clone(),
            diffs: vec![format!("Failed to read snapshot: {}", err)],
            expected: serde_json::Value::Null,
            actual: canonical_actual.clone(),
        })?;

        let parsed: serde_json::Value =
            serde_json::from_str(&raw).map_err(|err| SnapshotDiff {
                name: name.to_string(),
                path: path.clone(),
                diffs: vec![format!("Failed to parse snapshot JSON: {}", err)],
                expected: serde_json::Value::Null,
                actual: canonical_actual.clone(),
            })?;

        let canonical_expected = canonicalize_json(&parsed);
        let mut diffs = Vec::new();
        collect_json_diffs("$", &canonical_expected, &canonical_actual, &mut diffs);

        if diffs.is_empty() {
            Ok(())
        } else {
            Err(SnapshotDiff {
                name: name.to_string(),
                path,
                diffs,
                expected: canonical_expected,
                actual: canonical_actual,
            })
        }
    }
}

fn canonicalize_json(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut sorted: BTreeMap<&String, serde_json::Value> = BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k, canonicalize_json(v));
            }
            let mut out = serde_json::Map::new();
            for (k, v) in sorted {
                out.insert(k.clone(), v);
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(canonicalize_json).collect())
        }
        other => other.clone(),
    }
}

fn write_canonical_snapshot(path: &std::path::Path, value: &serde_json::Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let pretty = serde_json::to_string_pretty(value).map_err(|e| e.to_string())?;
    std::fs::write(path, format!("{}\n", pretty)).map_err(|e| e.to_string())
}

fn format_object_path(base: &str, key: &str) -> String {
    let is_ident = !key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_');
    if is_ident {
        format!("{}.{}", base, key)
    } else {
        format!("{}[{:?}]", base, key)
    }
}

fn collect_json_diffs(
    path: &str,
    expected: &serde_json::Value,
    actual: &serde_json::Value,
    diffs: &mut Vec<String>,
) {
    if expected == actual {
        return;
    }

    match (expected, actual) {
        (serde_json::Value::Object(exp_map), serde_json::Value::Object(act_map)) => {
            let mut keys: Vec<&String> = exp_map.keys().chain(act_map.keys()).collect();
            keys.sort();
            keys.dedup();
            for key in keys {
                let child_path = format_object_path(path, key);
                match (exp_map.get(key), act_map.get(key)) {
                    (Some(ev), Some(av)) => collect_json_diffs(&child_path, ev, av, diffs),
                    (Some(ev), None) => diffs.push(format!(
                        "{}: missing key (expected {})",
                        child_path, ev
                    )),
                    (None, Some(av)) => diffs.push(format!(
                        "{}: unexpected key (got {})",
                        child_path, av
                    )),
                    (None, None) => {}
                }
            }
        }
        (serde_json::Value::Array(exp_arr), serde_json::Value::Array(act_arr)) => {
            if exp_arr.len() != act_arr.len() {
                diffs.push(format!(
                    "{}: array length expected {}, got {}",
                    path,
                    exp_arr.len(),
                    act_arr.len()
                ));
            }
            let min_len = exp_arr.len().min(act_arr.len());
            for i in 0..min_len {
                let child_path = format!("{}[{}]", path, i);
                collect_json_diffs(&child_path, &exp_arr[i], &act_arr[i], diffs);
            }
            if exp_arr.len() > min_len {
                for (i, ev) in exp_arr.iter().enumerate().skip(min_len) {
                    diffs.push(format!(
                        "{}[{}]: missing element (expected {})",
                        path, i, ev
                    ));
                }
            } else if act_arr.len() > min_len {
                for (i, av) in act_arr.iter().enumerate().skip(min_len) {
                    diffs.push(format!(
                        "{}[{}]: unexpected element (got {})",
                        path, i, av
                    ));
                }
            }
        }
        _ => {
            diffs.push(format!("{}: expected {}, got {}", path, expected, actual));
        }
    }
}

/// Result of a deterministic property-based test run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PropertyResult<T> {
    pub passed: bool,
    pub seed: u64,
    pub iterations_run: usize,
    pub counterexample: Option<T>,
    pub shrunk_counterexample: Option<T>,
    pub shrink_steps: usize,
}

/// Deterministic SplitMix64 PRNG helper for property-based testing.
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn gen_range_i64(&mut self, min: i64, max: i64) -> i64 {
        let span = (max as i128 - min as i128) as u128 + 1;
        let v = if span > (u64::MAX as u128) {
            let hi = (self.next_u64() as u128) << 64;
            let lo = self.next_u64() as u128;
            (hi | lo) % span
        } else {
            (self.next_u64() as u128) % span
        };
        (min as i128 + v as i128) as i64
    }

    fn gen_usize(&mut self, max_inclusive: usize) -> usize {
        if max_inclusive == 0 {
            0
        } else {
            (self.next_u64() as usize) % (max_inclusive + 1)
        }
    }
}

/// Deterministic property-based test runner with counterexample shrinking.
pub struct PropertyRunner;

impl PropertyRunner {
    /// Check an `i64` invariant over `iterations` pseudo-random inputs in `[min, max]`.
    ///
    /// On failure, shrinks the counterexample toward `0` (clamped to `[min, max]`) using
    /// binary search.
    pub fn check_i64<F>(
        seed: u64,
        iterations: usize,
        min: i64,
        max: i64,
        mut predicate: F,
    ) -> PropertyResult<i64>
    where
        F: FnMut(i64) -> bool,
    {
        assert!(
            min <= max,
            "PropertyRunner::check_i64 requires min ({}) <= max ({})",
            min,
            max
        );

        let mut rng = SplitMix64::new(seed);
        for i in 0..iterations {
            let candidate = rng.gen_range_i64(min, max);
            if !predicate(candidate) {
                let (shrunk, shrink_steps) = shrink_i64(candidate, min, max, &mut predicate);
                return PropertyResult {
                    passed: false,
                    seed,
                    iterations_run: i + 1,
                    counterexample: Some(candidate),
                    shrunk_counterexample: Some(shrunk),
                    shrink_steps,
                };
            }
        }

        PropertyResult {
            passed: true,
            seed,
            iterations_run: iterations,
            counterexample: None,
            shrunk_counterexample: None,
            shrink_steps: 0,
        }
    }

    /// Check a string invariant over `iterations` pseudo-random ASCII strings of length `0..=max_len`.
    ///
    /// On failure, shrinks the counterexample toward a shorter string via binary prefix search
    /// followed by linear single-character removal.
    pub fn check_string<F>(
        seed: u64,
        iterations: usize,
        max_len: usize,
        mut predicate: F,
    ) -> PropertyResult<String>
    where
        F: FnMut(&str) -> bool,
    {
        const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789_-";
        let mut rng = SplitMix64::new(seed);

        for i in 0..iterations {
            let len = rng.gen_usize(max_len);
            let mut candidate = String::with_capacity(len);
            for _ in 0..len {
                let idx = (rng.next_u64() as usize) % ALPHABET.len();
                candidate.push(ALPHABET[idx] as char);
            }

            if !predicate(&candidate) {
                let (shrunk, shrink_steps) = shrink_string(&candidate, &mut predicate);
                return PropertyResult {
                    passed: false,
                    seed,
                    iterations_run: i + 1,
                    counterexample: Some(candidate),
                    shrunk_counterexample: Some(shrunk),
                    shrink_steps,
                };
            }
        }

        PropertyResult {
            passed: true,
            seed,
            iterations_run: iterations,
            counterexample: None,
            shrunk_counterexample: None,
            shrink_steps: 0,
        }
    }
}

fn shrink_i64<F>(failing: i64, min: i64, max: i64, predicate: &mut F) -> (i64, usize)
where
    F: FnMut(i64) -> bool,
{
    let target = 0_i64.clamp(min, max);
    if failing == target {
        return (target, 0);
    }

    let mut steps = 1;
    if !predicate(target) {
        return (target, steps);
    }

    let mut lo = target as i128;
    let mut hi = failing as i128;
    while (hi - lo).abs() > 1 {
        let mid = lo + (hi - lo) / 2;
        let mid_val = mid as i64;
        steps += 1;
        if !predicate(mid_val) {
            hi = mid;
        } else {
            lo = mid;
        }
    }

    (hi as i64, steps)
}

fn shrink_string<F>(failing: &str, predicate: &mut F) -> (String, usize)
where
    F: FnMut(&str) -> bool,
{
    if failing.is_empty() {
        return (String::new(), 0);
    }

    let mut steps = 1;
    if !predicate("") {
        return (String::new(), steps);
    }

    // Phase 1: Binary search on prefix length.
    let chars: Vec<char> = failing.chars().collect();
    let mut lo = 0usize;
    let mut hi = chars.len();
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        let prefix: String = chars[..mid].iter().collect();
        steps += 1;
        if !predicate(&prefix) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    let mut best: String = chars[..hi].iter().collect();

    // Phase 2: Linear single-character deletion pass (bounded for large inputs).
    if best.chars().count() <= 128 {
        loop {
            let best_chars: Vec<char> = best.chars().collect();
            if best_chars.len() <= 1 {
                break;
            }
            let mut shrank = false;
            for remove_idx in 0..best_chars.len() {
                let candidate: String = best_chars
                    .iter()
                    .enumerate()
                    .filter(|(idx, _)| *idx != remove_idx)
                    .map(|(_, c)| *c)
                    .collect();
                steps += 1;
                if !predicate(&candidate) {
                    best = candidate;
                    shrank = true;
                    break;
                }
            }
            if !shrank {
                break;
            }
        }
    }

    (best, steps)
}

async fn exec_sql_collect(
    engine: &crate::engine::MiracleEngine,
    sql: &str,
) -> Result<Vec<arrow::record_batch::RecordBatch>, String> {
    let df = engine.query(sql).await.map_err(|e| e.to_string())?;
    df.collect().await.map_err(|e| e.to_string())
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;

    async fn setup_test_engine() -> crate::engine::MiracleEngine {
        let engine = crate::engine::MiracleEngine::new().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["alpha", "beta"])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("test_items", Arc::new(table))
            .unwrap();
        engine
    }

    #[tokio::test]
    async fn test_run_suite_with_engine_all_expectations() {
        let engine = setup_test_engine().await;
        let runner = TestRunner::new();

        let suite = TestSuite {
            name: "engine_expectations".to_string(),
            tests: vec![
                TestRunner::test(
                    "row_count_pass",
                    "SELECT id, label FROM test_items ORDER BY id",
                    TestExpectation::RowCount(2),
                ),
                TestRunner::test(
                    "row_count_fail",
                    "SELECT id, label FROM test_items ORDER BY id",
                    TestExpectation::RowCount(99),
                ),
                TestRunner::test(
                    "rows_equal_pass",
                    "SELECT id, label FROM test_items ORDER BY id",
                    TestExpectation::RowsEqual(vec![
                        serde_json::json!({"id": 1, "label": "alpha"}),
                        serde_json::json!({"id": 2, "label": "beta"}),
                    ]),
                ),
                TestRunner::test(
                    "rows_equal_fail",
                    "SELECT id, label FROM test_items ORDER BY id",
                    TestExpectation::RowsEqual(vec![
                        serde_json::json!({"id": 1, "label": "wrong"}),
                    ]),
                ),
                TestRunner::test(
                    "contains_pass",
                    "SELECT id, label FROM test_items ORDER BY id",
                    TestExpectation::Contains(serde_json::json!({"id": 2, "label": "beta"})),
                ),
                TestRunner::test(
                    "contains_fail",
                    "SELECT id, label FROM test_items ORDER BY id",
                    TestExpectation::Contains(serde_json::json!({"id": 9, "label": "missing"})),
                ),
                TestRunner::test(
                    "error_pass",
                    "SELECT * FROM nonexistent_table_abc",
                    TestExpectation::Error("nonexistent_table_abc".to_string()),
                ),
                TestRunner::test(
                    "error_fail_succeeded",
                    "SELECT id FROM test_items",
                    TestExpectation::Error("boom".to_string()),
                ),
                TestRunner::test(
                    "error_fail_mismatch",
                    "SELECT * FROM nonexistent_table_abc",
                    TestExpectation::Error("unrelated_token_zzz".to_string()),
                ),
                TestRunner::test(
                    "success_pass",
                    "SELECT id FROM test_items",
                    TestExpectation::Success,
                ),
                TestRunner::test(
                    "success_fail",
                    "SELECT * FROM nonexistent_table_abc",
                    TestExpectation::Success,
                ),
            ],
        };

        let result = runner.run_suite_with_engine(&suite, &engine).await;
        assert_eq!(result.total_tests, 11);
        assert_eq!(result.passed, 5);
        assert_eq!(result.failed, 6);

        let by_name: HashMap<&str, &TestResult> = result
            .results
            .iter()
            .map(|r| (r.name.as_str(), r))
            .collect();

        assert!(by_name["row_count_pass"].passed);
        assert_eq!(
            by_name["row_count_pass"].assertions[0].actual.as_deref(),
            Some("2")
        );
        assert!(!by_name["row_count_fail"].passed);
        assert_eq!(
            by_name["row_count_fail"].assertions[0].expected.as_deref(),
            Some("99")
        );
        assert_eq!(
            by_name["row_count_fail"].assertions[0].actual.as_deref(),
            Some("2")
        );

        assert!(by_name["rows_equal_pass"].passed);
        assert!(!by_name["rows_equal_fail"].passed);
        assert!(by_name["contains_pass"].passed);
        assert!(!by_name["contains_fail"].passed);
        assert!(by_name["error_pass"].passed);
        assert!(by_name["error_pass"].error.is_none());
        assert!(!by_name["error_fail_succeeded"].passed);
        assert!(!by_name["error_fail_mismatch"].passed);
        assert!(by_name["error_fail_mismatch"].error.is_some());
        assert!(by_name["success_pass"].passed);
        assert!(!by_name["success_fail"].passed);
        assert!(by_name["success_fail"].error.is_some());
    }

    #[tokio::test]
    async fn test_run_test_with_engine_runs_setup_and_teardown_on_failure() {
        let engine = setup_test_engine().await;
        let runner = TestRunner::new();

        let case = TestCase {
            name: "setup_teardown_on_fail".to_string(),
            setup_sql: vec![
                "CREATE TABLE temp_teardown_check (id INT)".to_string(),
                "INSERT INTO temp_teardown_check VALUES (1)".to_string(),
            ],
            test_sql: "SELECT id FROM temp_teardown_check".to_string(),
            expected: TestExpectation::RowCount(5),
            teardown_sql: vec!["DROP TABLE temp_teardown_check".to_string()],
        };

        let res = runner.run_test_with_engine(&case, &engine).await;
        assert!(!res.passed);
        assert_eq!(res.assertions[0].expected.as_deref(), Some("5"));
        assert_eq!(res.assertions[0].actual.as_deref(), Some("1"));

        // Teardown must have dropped the table even though the test failed
        assert!(engine.query("SELECT * FROM temp_teardown_check").await.is_err());

        // Setup failure should also still run teardown
        let setup_fail_case = TestCase {
            name: "setup_fail_still_teardowns".to_string(),
            setup_sql: vec![
                "CREATE TABLE temp_setup_fail (id INT)".to_string(),
                "SELECT * FROM definitely_missing_setup_table".to_string(),
            ],
            test_sql: "SELECT 1".to_string(),
            expected: TestExpectation::Success,
            teardown_sql: vec!["DROP TABLE temp_setup_fail".to_string()],
        };

        let res2 = runner.run_test_with_engine(&setup_fail_case, &engine).await;
        assert!(!res2.passed);
        assert!(res2.error.as_deref().unwrap_or("").contains("Setup failed"));
        assert!(engine.query("SELECT * FROM temp_setup_fail").await.is_err());
    }

    #[test]
    fn test_snapshot_tester_create_match_mismatch_update() {
        let dir = tempfile::TempDir::new().unwrap();
        let tester = SnapshotTester::new(dir.path());

        let initial = serde_json::json!({
            "z": 1,
            "a": { "name": "alpha", "items": [10, 20] }
        });

        // Create golden file when missing
        assert!(tester.assert_matches("report", &initial, false).is_ok());
        let golden_path = tester.snapshot_path("report");
        assert!(golden_path.exists());

        // Verify canonical key ordering on disk
        let raw = std::fs::read_to_string(&golden_path).unwrap();
        let a_pos = raw.find("\"a\"").unwrap();
        let z_pos = raw.find("\"z\"").unwrap();
        assert!(a_pos < z_pos, "snapshot keys should be canonically sorted");

        // Match equivalent object with different key order
        let reordered = serde_json::json!({
            "a": { "items": [10, 20], "name": "alpha" },
            "z": 1
        });
        assert!(tester.assert_matches("report", &reordered, false).is_ok());

        // Mismatch reports exact JSON-path diffs
        let modified = serde_json::json!({
            "a": { "name": "beta", "items": [10, 99, 30] },
            "extra": true
        });
        let diff = tester
            .assert_matches("report", &modified, false)
            .unwrap_err();
        assert_eq!(diff.name, "report");
        assert!(diff.diffs.iter().any(|d| d.contains("$.a.name")));
        assert!(diff.diffs.iter().any(|d| d.contains("$.a.items[1]")));
        assert!(diff.diffs.iter().any(|d| d.contains("$.a.items[2]")));
        assert!(diff.diffs.iter().any(|d| d.contains("$.z")));
        assert!(diff.diffs.iter().any(|d| d.contains("$.extra")));

        // Update overwrites golden file and subsequent match passes
        assert!(tester.assert_matches("report", &modified, true).is_ok());
        assert!(tester.assert_matches("report", &modified, false).is_ok());
    }

    #[test]
    fn test_property_runner_i64_pass_and_shrink() {
        let pass = PropertyRunner::check_i64(42, 200, -100, 100, |x| (-100..=100).contains(&x));
        assert!(pass.passed);
        assert_eq!(pass.iterations_run, 200);
        assert_eq!(pass.counterexample, None);
        assert_eq!(pass.shrunk_counterexample, None);

        // Failing invariant: x < 50 should shrink precisely to 50
        let fail_pos = PropertyRunner::check_i64(7, 500, -1000, 1000, |x| x < 50);
        assert!(!fail_pos.passed);
        assert!(fail_pos.counterexample.unwrap() >= 50);
        assert_eq!(fail_pos.shrunk_counterexample, Some(50));
        assert!(fail_pos.shrink_steps > 0);

        // Negative side invariant: x > -50 should shrink precisely to -50
        let fail_neg = PropertyRunner::check_i64(99, 500, -1000, 1000, |x| x > -50);
        assert!(!fail_neg.passed);
        assert!(fail_neg.counterexample.unwrap() <= -50);
        assert_eq!(fail_neg.shrunk_counterexample, Some(-50));

        // Deterministic replay with same seed
        let fail_pos_repeat = PropertyRunner::check_i64(7, 500, -1000, 1000, |x| x < 50);
        assert_eq!(fail_pos, fail_pos_repeat);
    }

    #[test]
    fn test_property_runner_string_pass_and_shrink() {
        let pass = PropertyRunner::check_string(123, 200, 32, |s| s.len() <= 32 && s.is_ascii());
        assert!(pass.passed);
        assert_eq!(pass.iterations_run, 200);
        assert_eq!(pass.counterexample, None);

        // Length invariant: should shrink to exact minimal failing length 6
        let fail_len = PropertyRunner::check_string(123, 500, 40, |s| s.len() <= 5);
        assert!(!fail_len.passed);
        let original = fail_len.counterexample.unwrap();
        let shrunk = fail_len.shrunk_counterexample.unwrap();
        assert!(original.len() > 5);
        assert_eq!(shrunk.len(), 6);
        assert!(fail_len.shrink_steps > 0);

        // Content invariant: must not contain 'a' should shrink to "a"
        let fail_char = PropertyRunner::check_string(55, 500, 30, |s| !s.contains('a'));
        assert!(!fail_char.passed);
        assert_eq!(fail_char.shrunk_counterexample.as_deref(), Some("a"));
    }
}
