//! Nucleus REST API - Reactive Data System Endpoints
//!
//! Provides REST endpoints for atoms, spin, electrons, and triggers

use crate::nucleus::{Atom, Cause, CauseSource, NucleusSystem, TriggerCondition};
use axum::{
    extract::{Extension, Json, Path, Query},
    http::StatusCode,
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse,
    },
    routing::{delete, get, post, put},
    Router,
};
use futures::Stream;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::sync::Arc;
use tokio_stream::wrappers::{errors::BroadcastStreamRecvError, BroadcastStream};
use tokio_stream::StreamExt as _;

// =============================================================================
// Request/Response Types
// =============================================================================

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CauseInput {
    #[serde(default)]
    pub source: Option<CauseSource>,
    #[serde(default)]
    pub source_id: Option<String>,
    pub reason: String,
    #[serde(default)]
    pub at: Option<i64>,
}

impl CauseInput {
    pub fn into_cause(self, default_source: CauseSource) -> Cause {
        Cause {
            source: self.source.unwrap_or(default_source),
            source_id: self.source_id,
            reason: self.reason,
            at: self.at.unwrap_or_else(|| chrono::Utc::now().timestamp()),
        }
    }
}

#[derive(Deserialize)]
pub struct CreateAtomRequest {
    pub id: String,
    pub nucleus: serde_json::Value,
    pub spin: Option<f64>,
    pub electrons: Option<Vec<String>>,
    #[serde(default)]
    pub cause: Option<CauseInput>,
}

#[derive(Deserialize)]
pub struct UpdateNucleusRequest {
    pub nucleus: serde_json::Value,
    #[serde(default)]
    pub cause: Option<CauseInput>,
}

#[derive(Deserialize)]
pub struct UpdateSpinRequest {
    pub spin: f64,
    #[serde(default)]
    pub cause: Option<CauseInput>,
}

#[derive(Deserialize)]
pub struct AddElectronRequest {
    pub electron_id: String,
}

#[derive(Deserialize)]
pub struct CreateTriggerRequest {
    pub id: String,
    pub condition_type: String,
    pub threshold: Option<f64>,
}

#[derive(Deserialize)]
pub struct QueryParams {
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

#[derive(Deserialize)]
pub struct SunflowerParams {
    pub spacing: Option<f64>,
}

#[derive(Default, Deserialize)]
pub struct SimulateRequest {
    pub dt_secs: Option<f64>,
    pub decay_rate: Option<f64>,
}

#[derive(Serialize)]
pub struct AtomResponse {
    pub id: String,
    pub nucleus: serde_json::Value,
    pub electrons: Vec<String>,
    pub spin: f64,
    pub version: u64,
    pub last_updated: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_cause: Option<Cause>,
}

impl From<Atom> for AtomResponse {
    fn from(atom: Atom) -> Self {
        Self {
            id: atom.id,
            nucleus: atom.nucleus,
            electrons: atom.electrons,
            spin: atom.spin,
            version: atom.version,
            last_updated: atom.last_updated,
            last_cause: atom.last_cause,
        }
    }
}

#[derive(Serialize)]
pub struct TriggerResponse {
    pub id: String,
    pub condition: String,
    pub active: bool,
}

// =============================================================================
// Routes
// =============================================================================

pub fn routes(nucleus: Arc<NucleusSystem>) -> Router {
    Router::new()
        // Atoms
        .route("/atoms", get(list_atoms).post(create_atom))
        .route(
            "/atoms/:id",
            get(get_atom).put(update_atom).delete(delete_atom),
        )
        .route("/atoms/:id/nucleus", put(update_nucleus))
        .route("/atoms/:id/spin", put(update_spin).get(get_spin))
        .route(
            "/atoms/:id/electrons",
            get(list_electrons).post(add_electron),
        )
        .route("/atoms/:id/electrons/:electron_id", delete(remove_electron))
        // Live SSE stream
        .route("/stream", get(stream_changes))
        // Triggers
        .route("/triggers", get(list_triggers).post(create_trigger))
        .route("/triggers/:id", delete(delete_trigger))
        // Computed
        .route("/computed", get(list_computed))
        // Topology & Simulation
        .route("/topology", get(get_topology))
        .route("/sunflower", get(get_sunflower_topology))
        .route("/simulate", post(simulate_step))
        // Bulk
        .route("/bulk/atoms", post(bulk_create_atoms))
        .route("/bulk/spin", post(bulk_update_spin))
        // Stats
        .route("/stats", get(get_stats))
        .layer(Extension(nucleus))
}

// =============================================================================
// Atom Handlers
// =============================================================================

async fn list_atoms(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Query(params): Query<QueryParams>,
) -> impl IntoResponse {
    let atoms = nucleus.list_atoms().await;
    let limit = params.limit.unwrap_or(100);
    let offset = params.offset.unwrap_or(0);

    let result: Vec<AtomResponse> = atoms
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|a| a.into())
        .collect();

    Json(result)
}

async fn create_atom(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Json(req): Json<CreateAtomRequest>,
) -> impl IntoResponse {
    let id = req.id.clone();
    match req.cause {
        Some(cause) => {
            nucleus
                .create_atom_with_cause(
                    &req.id,
                    req.nucleus.clone(),
                    Some(cause.into_cause(CauseSource::External)),
                )
                .await;
        }
        None => {
            nucleus.create_atom(&req.id, req.nucleus.clone()).await;
        }
    }

    if let Some(spin) = req.spin {
        nucleus.update_spin_with_cause(&id, spin, None).await;
    }

    if let Some(electrons) = req.electrons {
        for electron_id in electrons {
            nucleus.add_electron(&id, &electron_id).await;
        }
    }

    (
        StatusCode::CREATED,
        Json(serde_json::json!({
            "id": id,
            "message": "Atom created"
        })),
    )
}

async fn get_atom(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match nucleus.get_atom(&id).await {
        Some(atom) => (
            StatusCode::OK,
            Json(serde_json::json!(AtomResponse::from(atom))),
        ),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "Atom not found"})),
        ),
    }
}

async fn update_atom(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Path(id): Path<String>,
    Json(req): Json<UpdateNucleusRequest>,
) -> impl IntoResponse {
    let cause = req.cause.map(|c| c.into_cause(CauseSource::External));
    if nucleus
        .update_nucleus_with_cause(&id, req.nucleus, cause)
        .await
    {
        Json(serde_json::json!({"message": "Atom updated"}))
    } else {
        Json(serde_json::json!({"error": "Atom not found"}))
    }
}

async fn delete_atom(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    if nucleus.delete_atom(&id).await {
        Json(serde_json::json!({"message": "Atom deleted"}))
    } else {
        Json(serde_json::json!({"error": "Atom not found"}))
    }
}

async fn update_nucleus(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Path(id): Path<String>,
    Json(req): Json<UpdateNucleusRequest>,
) -> impl IntoResponse {
    let cause = req.cause.map(|c| c.into_cause(CauseSource::External));
    if nucleus
        .update_nucleus_with_cause(&id, req.nucleus, cause)
        .await
    {
        Json(serde_json::json!({"message": "Nucleus updated"}))
    } else {
        Json(serde_json::json!({"error": "Atom not found"}))
    }
}

async fn update_spin(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Path(id): Path<String>,
    Json(req): Json<UpdateSpinRequest>,
) -> impl IntoResponse {
    let cause = req.cause.map(|c| c.into_cause(CauseSource::External));
    if nucleus.update_spin_with_cause(&id, req.spin, cause).await {
        Json(serde_json::json!({"spin": req.spin, "message": "Spin updated"}))
    } else {
        Json(serde_json::json!({"error": "Atom not found"}))
    }
}

async fn get_spin(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match nucleus.get_atom(&id).await {
        Some(atom) => Json(serde_json::json!({"id": id, "spin": atom.spin})),
        None => Json(serde_json::json!({"error": "Atom not found"})),
    }
}

// =============================================================================
// Electron Handlers
// =============================================================================

async fn list_electrons(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match nucleus.get_atom(&id).await {
        Some(atom) => Json(serde_json::json!({"electrons": atom.electrons})),
        None => Json(serde_json::json!({"error": "Atom not found"})),
    }
}

async fn add_electron(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Path(id): Path<String>,
    Json(req): Json<AddElectronRequest>,
) -> impl IntoResponse {
    if nucleus.add_electron(&id, &req.electron_id).await {
        Json(serde_json::json!({"message": "Electron added"}))
    } else {
        Json(serde_json::json!({"error": "Atom not found"}))
    }
}

async fn remove_electron(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Path((id, electron_id)): Path<(String, String)>,
) -> impl IntoResponse {
    if nucleus.remove_electron(&id, &electron_id).await {
        Json(serde_json::json!({"message": "Electron removed"}))
    } else {
        Json(serde_json::json!({"error": "Atom not found"}))
    }
}

// =============================================================================
// Trigger Handlers
// =============================================================================

async fn list_triggers(Extension(nucleus): Extension<Arc<NucleusSystem>>) -> impl IntoResponse {
    let triggers = nucleus.list_triggers().await;
    Json(
        triggers
            .into_iter()
            .map(|(id, cond)| TriggerResponse {
                id,
                condition: format!("{:?}", cond),
                active: true,
            })
            .collect::<Vec<_>>(),
    )
}

async fn create_trigger(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Json(req): Json<CreateTriggerRequest>,
) -> impl IntoResponse {
    let trigger_id = req.id.clone();
    let condition = match req.condition_type.as_str() {
        "spin_above" => TriggerCondition::SpinAbove(req.threshold.unwrap_or(0.0)),
        "spin_below" => TriggerCondition::SpinBelow(req.threshold.unwrap_or(0.0)),
        "any_change" => TriggerCondition::AnyChange,
        field => TriggerCondition::FieldChanged(field.to_string()),
    };

    let tid = trigger_id.clone();
    nucleus
        .add_trigger(&trigger_id, condition, move |atom, change| {
            tracing::info!(
                "Trigger {} fired for atom {}: {:?}",
                tid,
                atom.id,
                change.change_type
            );
        })
        .await;

    (
        StatusCode::CREATED,
        Json(serde_json::json!({
            "id": trigger_id,
            "message": "Trigger created"
        })),
    )
}

async fn delete_trigger(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    nucleus.remove_trigger(&id).await;
    Json(serde_json::json!({"message": "Trigger deleted"}))
}

// =============================================================================
// Other Handlers
// =============================================================================

async fn list_computed(Extension(nucleus): Extension<Arc<NucleusSystem>>) -> impl IntoResponse {
    let computed = nucleus.list_computed().await;
    Json(computed)
}

async fn get_topology(Extension(nucleus): Extension<Arc<NucleusSystem>>) -> impl IntoResponse {
    let topology = nucleus.get_topology().await;
    Json(topology)
}

async fn get_sunflower_topology(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Query(params): Query<SunflowerParams>,
) -> impl IntoResponse {
    let spacing = params
        .spacing
        .filter(|s| s.is_finite() && *s >= 0.0)
        .unwrap_or(10.0);
    Json(nucleus.sunflower_topology(spacing).await)
}

async fn simulate_step(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: SimulateRequest = if body.is_empty() {
        SimulateRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(parsed) => parsed,
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "error": format!("Invalid JSON body: {}", err) })),
                )
                    .into_response();
            }
        }
    };
    let dt_secs = req.dt_secs.unwrap_or(1.0);
    let decay_rate = req.decay_rate.unwrap_or(0.1);
    let result = nucleus.step_simulation(dt_secs, decay_rate).await;
    (StatusCode::OK, Json(result)).into_response()
}

async fn get_stats(Extension(nucleus): Extension<Arc<NucleusSystem>>) -> impl IntoResponse {
    let count = nucleus.count().await;
    let triggers = nucleus.list_triggers().await;
    Json(serde_json::json!({
        "atom_count": count,
        "trigger_count": triggers.len(),
    }))
}

async fn stream_changes(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let stream = BroadcastStream::new(nucleus.subscribe()).map(|item| match item {
        Ok(change) => {
            let event = Event::default()
                .event("atom_change")
                .json_data(&change)
                .unwrap_or_else(|_| {
                    let fallback = serde_json::to_string(&change).unwrap_or_default();
                    Event::default().event("atom_change").data(fallback)
                });
            Ok(event)
        }
        Err(BroadcastStreamRecvError::Lagged(skipped)) => Ok(Event::default()
            .event("lagged")
            .data(format!("skipped {} events", skipped))),
    });

    Sse::new(stream).keep_alive(KeepAlive::default())
}

// =============================================================================
// Bulk Operations
// =============================================================================

#[derive(Deserialize)]
pub struct BulkCreateRequest {
    pub atoms: Vec<CreateAtomRequest>,
}

async fn bulk_create_atoms(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Json(req): Json<BulkCreateRequest>,
) -> impl IntoResponse {
    let mut created = 0;
    for atom_req in req.atoms {
        let id = atom_req.id.clone();
        match atom_req.cause {
            Some(cause) => {
                nucleus
                    .create_atom_with_cause(
                        &id,
                        atom_req.nucleus,
                        Some(cause.into_cause(CauseSource::External)),
                    )
                    .await;
            }
            None => {
                nucleus.create_atom(&id, atom_req.nucleus).await;
            }
        }
        if let Some(spin) = atom_req.spin {
            nucleus.update_spin_with_cause(&id, spin, None).await;
        }
        created += 1;
    }

    Json(serde_json::json!({
        "created": created,
        "message": "Bulk create complete"
    }))
}

#[derive(Deserialize)]
pub struct BulkSpinUpdate {
    pub id: String,
    pub spin: f64,
    #[serde(default)]
    pub cause: Option<CauseInput>,
}

#[derive(Deserialize)]
pub struct BulkSpinRequest {
    pub updates: Vec<BulkSpinUpdate>,
}

async fn bulk_update_spin(
    Extension(nucleus): Extension<Arc<NucleusSystem>>,
    Json(req): Json<BulkSpinRequest>,
) -> impl IntoResponse {
    let mut updated = 0;
    for update in req.updates {
        let cause = update.cause.map(|c| c.into_cause(CauseSource::External));
        if nucleus
            .update_spin_with_cause(&update.id, update.spin, cause)
            .await
        {
            updated += 1;
        }
    }

    Json(serde_json::json!({
        "updated": updated,
        "message": "Bulk spin update complete"
    }))
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{header, Method, Request};
    use tower::ServiceExt;

    fn app(nucleus: Arc<NucleusSystem>) -> Router {
        Router::new().nest("/nucleus", routes(nucleus))
    }

    async fn read_json(response: axum::response::Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn create_atom_with_cause_and_spin_persists_last_cause() {
        let nucleus = Arc::new(NucleusSystem::new());
        let router = app(nucleus);

        let create_body = serde_json::json!({
            "id": "order-42",
            "nucleus": {"status": "flagged"},
            "spin": 0.85,
            "cause": {
                "source": "sql",
                "source_id": "orders:42",
                "reason": "high value anomaly",
                "at": 1700000000
            }
        });

        let create_resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/nucleus/atoms")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&create_body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::CREATED);

        let get_resp = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/nucleus/atoms/order-42")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);

        let json = read_json(get_resp).await;
        assert_eq!(json["id"], "order-42");
        assert_eq!(json["spin"], 0.85);
        assert_eq!(json["last_cause"]["source"], "sql");
        assert_eq!(json["last_cause"]["source_id"], "orders:42");
        assert_eq!(json["last_cause"]["reason"], "high value anomaly");
        assert_eq!(json["last_cause"]["at"], 1700000000);
    }

    #[tokio::test]
    async fn update_spin_without_cause_preserves_last_cause() {
        let nucleus = Arc::new(NucleusSystem::new());
        let router = app(nucleus);

        let create_body = serde_json::json!({
            "id": "alert-1",
            "nucleus": {"label": "Latency spike"},
            "spin": 0.4,
            "cause": {
                "source_id": "pager:101",
                "reason": "p99 latency exceeded threshold"
            }
        });

        let create_resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/nucleus/atoms")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&create_body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::CREATED);

        let spin_body = serde_json::json!({ "spin": 0.92 });
        let spin_resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PUT)
                    .uri("/nucleus/atoms/alert-1/spin")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&spin_body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(spin_resp.status(), StatusCode::OK);

        let get_resp = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/nucleus/atoms/alert-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);

        let json = read_json(get_resp).await;
        assert_eq!(json["spin"], 0.92);
        assert_eq!(json["last_cause"]["source"], "external");
        assert_eq!(json["last_cause"]["source_id"], "pager:101");
        assert_eq!(
            json["last_cause"]["reason"],
            "p99 latency exceeded threshold"
        );
    }

    #[tokio::test]
    async fn update_spin_with_new_cause_replaces_last_cause() {
        let nucleus = Arc::new(NucleusSystem::new());
        let router = app(nucleus);

        let create_body = serde_json::json!({
            "id": "alert-2",
            "nucleus": {"label": "Queue depth"},
            "spin": 0.3,
            "cause": {
                "source": "external",
                "reason": "initial warning"
            }
        });

        let create_resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/nucleus/atoms")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&create_body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::CREATED);

        let spin_body = serde_json::json!({
            "spin": 0.98,
            "cause": {
                "source": "tantivy",
                "source_id": "log:77",
                "reason": "error burst detected",
                "at": 1700000123
            }
        });
        let spin_resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PUT)
                    .uri("/nucleus/atoms/alert-2/spin")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&spin_body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(spin_resp.status(), StatusCode::OK);

        let get_resp = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/nucleus/atoms/alert-2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);

        let json = read_json(get_resp).await;
        assert_eq!(json["spin"], 0.98);
        assert_eq!(json["last_cause"]["source"], "tantivy");
        assert_eq!(json["last_cause"]["source_id"], "log:77");
        assert_eq!(json["last_cause"]["reason"], "error burst detected");
        assert_eq!(json["last_cause"]["at"], 1700000123);
    }

    #[tokio::test]
    async fn stream_endpoint_returns_event_stream() {
        let nucleus = Arc::new(NucleusSystem::new());
        let router = app(nucleus);

        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/nucleus/stream")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            content_type.starts_with("text/event-stream"),
            "expected text/event-stream content-type, got: {}",
            content_type
        );
    }

    #[tokio::test]
    async fn sunflower_and_simulate_endpoints_work() {
        let nucleus = Arc::new(NucleusSystem::new());
        nucleus
            .create_atom_with_cause(
                "alpha",
                serde_json::json!({"k": 1}),
                Some(Cause::new(CauseSource::Sql, "seed cause")),
            )
            .await;
        nucleus.create_atom("beta", serde_json::json!({"k": 2})).await;
        nucleus.add_electron("alpha", "beta").await;
        nucleus.update_spin_with_cause("alpha", 1.0, None).await;

        let router = app(nucleus);

        let sf_resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/nucleus/sunflower?spacing=5")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sf_resp.status(), StatusCode::OK);
        let sf_json = read_json(sf_resp).await;
        assert_eq!(sf_json["points"].as_array().unwrap().len(), 2);
        assert!((sf_json["points"][0]["radius"].as_f64().unwrap() - 5.0).abs() < 1e-9);
        assert_eq!(sf_json["edges"], serde_json::json!([["alpha", "beta"]]));

        let sim_resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/nucleus/simulate")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&serde_json::json!({
                            "dt_secs": 1.0,
                            "decay_rate": 0.5
                        }))
                        .unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sim_resp.status(), StatusCode::OK);
        let sim_json = read_json(sim_resp).await;
        assert_eq!(sim_json["atoms_updated"], 1);
        assert_eq!(sim_json["dt_secs"], 1.0);

        // Empty body uses defaults (dt_secs=1.0, decay_rate=0.1).
        let default_sim_resp = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/nucleus/simulate")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(default_sim_resp.status(), StatusCode::OK);
        let default_sim_json = read_json(default_sim_resp).await;
        assert_eq!(default_sim_json["atoms_updated"], 1);
        assert_eq!(default_sim_json["dt_secs"], 1.0);
    }
}
