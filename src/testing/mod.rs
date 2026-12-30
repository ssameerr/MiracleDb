//! Testing Module - Testing utilities for MiracleDb
pub mod chaos;
pub mod feature_coverage;

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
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
}
