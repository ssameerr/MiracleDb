//! Analytics, Financial Regulatory, GDPR Governance, and Workflow REST API.

use axum::{
    extract::{Extension, Path, Query},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

use crate::engine::MiracleEngine;
use crate::financial::{
    decimal::Decimal, export_regulatory_csv, generate_trial_balance, Entry, Ledger, Transaction,
};
use crate::governance::GovernanceManager;
use crate::matview::olap::execute_olap_cube;
use crate::workflow::{ExecutionStatus, Workflow, WorkflowEngine};

/// Maximum number of workflow steps executed in a single synchronous `/workflows/run` request.
const MAX_WORKFLOW_STEPS: usize = 1000;

/// Build the analytics / financial / GDPR / workflow router.
pub fn routes() -> Router {
    Router::new()
        .route("/analytics/cube", post(olap_cube_handler))
        .route("/financial/trial-balance", post(trial_balance_handler))
        .route("/gdpr/export/:user_id", get(gdpr_export_handler))
        .route("/gdpr/erase/:user_id", delete(gdpr_erase_handler))
        .route("/workflows/run", post(workflow_run_handler))
}

// ---------------------------------------------------------------------------
// OLAP Cube
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct OlapCubeRequest {
    pub table: String,
    pub dimensions: Vec<String>,
    pub measure_expr: String,
}

#[derive(Debug, Serialize)]
pub struct OlapCubeResponse {
    pub table: String,
    pub dimensions: Vec<String>,
    pub measure_expr: String,
    pub row_count: usize,
    pub rows: Vec<serde_json::Value>,
}

async fn olap_cube_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
    Json(req): Json<OlapCubeRequest>,
) -> Response {
    match execute_olap_cube(&engine, &req.table, &req.dimensions, &req.measure_expr).await {
        Ok(rows) => {
            let row_count = rows.len();
            (
                StatusCode::OK,
                Json(OlapCubeResponse {
                    table: req.table,
                    dimensions: req.dimensions,
                    measure_expr: req.measure_expr,
                    row_count,
                    rows,
                }),
            )
                .into_response()
        }
        Err(err) => {
            let status = if err.starts_with("OLAP cube query failed:")
                || err.starts_with("OLAP cube collection failed:")
            {
                StatusCode::INTERNAL_SERVER_ERROR
            } else {
                StatusCode::BAD_REQUEST
            };
            (status, Json(serde_json::json!({ "error": err }))).into_response()
        }
    }
}

// ---------------------------------------------------------------------------
// Financial Regulatory Trial Balance
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct TrialBalanceQuery {
    #[serde(default)]
    pub format: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct TrialBalanceEntryInput {
    pub debit_account: String,
    pub credit_account: String,
    pub amount: f64,
}

fn default_currency() -> String {
    "USD".to_string()
}

#[derive(Debug, Deserialize)]
pub struct TrialBalanceRequest {
    #[serde(default = "default_currency")]
    pub currency: String,
    pub entries: Vec<TrialBalanceEntryInput>,
}

async fn trial_balance_handler(
    Query(query): Query<TrialBalanceQuery>,
    Json(req): Json<TrialBalanceRequest>,
) -> Response {
    let format = query
        .format
        .as_deref()
        .unwrap_or("json")
        .trim()
        .to_ascii_lowercase();
    if format != "json" && format != "csv" {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": format!("Unsupported format '{}'; expected 'json' or 'csv'", format)
            })),
        )
            .into_response();
    }

    let mut ledger = Ledger::new();
    let now = chrono::Utc::now().timestamp();

    for (idx, item) in req.entries.iter().enumerate() {
        let debit_account = item.debit_account.trim();
        let credit_account = item.credit_account.trim();
        if debit_account.is_empty() || credit_account.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": format!("Entry {} must specify non-empty debit_account and credit_account", idx)
                })),
            )
                .into_response();
        }
        if !item.amount.is_finite() || item.amount < 0.0 {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": format!("Entry {} amount must be a finite non-negative number", idx)
                })),
            )
                .into_response();
        }

        let amount = Decimal::from_f64(item.amount);
        let tx = Transaction {
            id: format!("entry-{}", idx),
            date: now,
            description: format!("{} -> {}", credit_account, debit_account),
            entries: vec![
                Entry {
                    account: debit_account.to_string(),
                    debit: Some(amount),
                    credit: None,
                },
                Entry {
                    account: credit_account.to_string(),
                    debit: None,
                    credit: Some(amount),
                },
            ],
        };
        if let Err(err) = ledger.record(tx) {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": err })),
            )
                .into_response();
        }
    }

    let report = generate_trial_balance(&ledger, &req.currency);
    if format == "csv" {
        let csv = export_regulatory_csv(&report);
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/csv; charset=utf-8")],
            csv,
        )
            .into_response()
    } else {
        (StatusCode::OK, Json(report)).into_response()
    }
}

// ---------------------------------------------------------------------------
// GDPR Export & Erasure
// ---------------------------------------------------------------------------

async fn gdpr_export_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
    Path(user_id): Path<String>,
) -> Response {
    let manager = GovernanceManager::new();
    match manager.export_user_data_with_engine(&user_id, &engine).await {
        Ok(export) => (StatusCode::OK, Json(export)).into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

async fn gdpr_erase_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
    Path(user_id): Path<String>,
) -> Response {
    let manager = GovernanceManager::new();
    match manager.execute_erasure_with_engine(&user_id, &engine).await {
        Ok(affected_tables) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "user_id": user_id,
                "erased": true,
                "affected_tables": affected_tables,
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

// ---------------------------------------------------------------------------
// Workflow Execution
// ---------------------------------------------------------------------------

async fn workflow_run_handler(
    Extension(engine): Extension<Arc<MiracleEngine>>,
    Json(workflow): Json<Workflow>,
) -> Response {
    let wf_engine = WorkflowEngine::new();
    wf_engine.attach_engine(engine).await;

    let workflow_id = workflow.id.clone();
    wf_engine.register(workflow).await;

    let exec_id = match wf_engine.start(&workflow_id, HashMap::new()).await {
        Ok(id) => id,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": err })),
            )
                .into_response();
        }
    };

    for _ in 0..MAX_WORKFLOW_STEPS {
        let Some(current) = wf_engine.get_execution(&exec_id).await else {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": "Workflow execution disappeared" })),
            )
                .into_response();
        };
        if current.status != ExecutionStatus::Running || current.current_step.is_none() {
            return (StatusCode::OK, Json(current)).into_response();
        }

        if let Err(err) = wf_engine.execute_step(&exec_id).await {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": err })),
            )
                .into_response();
        }
    }

    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({
            "error": format!("Workflow exceeded maximum step limit ({})", MAX_WORKFLOW_STEPS)
        })),
    )
        .into_response()
}
