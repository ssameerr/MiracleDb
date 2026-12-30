//! Why → Which → What → When → Where → How query surface.
//!
//! Fixed walk order for attention-driven queries:
//! 1. Why  — cause + spin
//! 2. Which — entity id (or similarity pick via hash-384)
//! 3. What — ontology type + payload
//! 4. When — event/change time
//! 5. Where — source of truth
//! 6. How  — next edges / suggested action links
//!
//! `KnowledgeWalk` is the live runtime path over `crate::knowledge`. It reads a
//! refreshable `SharedKnowledgeGraph` mounted by the server at startup and
//! rebuilt again when the Nucleus subscription loop sees atom changes. Nucleus
//! entity ids in this API are store-qualified as `nucleus:{atom_id}` to avoid
//! collisions with SQL, Tantivy, petgraph, and embedding ids; the bare
//! `/nucleus` REST API still uses the raw atom id alone.
//!
//! Keep `FakeGraph` only as a compact demo/test fallback.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use async_trait::async_trait;
use axum::{
    extract::{Extension, Path, Query},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};

use crate::knowledge::{
    embed_hash384, Entity, EntitySource, KnowledgeGraph, KnowledgeGraphStats, KnowledgeRebuilder,
    KnowledgeSnapshot, Ontology, RebuildStats, SharedKnowledgeGraph,
};
use crate::nucleus::{Atom, Cause, CauseSource, NucleusSystem};

const HASH384_DIMS: usize = 384;
const HASH384_MODEL: &str = "hash-384";

// =============================================================================
// Response / request types (walk card)
// =============================================================================

/// Why = cause + spin (reason for attention + urgency).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct WhyPart {
    pub cause: Option<Cause>,
    pub spin: f64,
}

/// Which = stable entity id.
///
/// Projected ids are store-qualified. For example, Nucleus atoms are surfaced
/// here as `nucleus:{atom_id}` even though the raw Nucleus REST endpoints use
/// the bare atom id.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct WhichPart {
    pub id: String,
}

/// What = ontology type + human label + payload.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct WhatPart {
    pub ontology_type: String,
    pub label: Option<String>,
    pub payload: serde_json::Value,
}

/// When = event / last-change time (unix seconds).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct WhenPart {
    pub at: i64,
}

/// Where = source of truth store.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WhereSource {
    Sql,
    Tantivy,
    Lance,
    Nucleus,
    Petgraph,
    Embedding,
    External,
    Unknown,
}

impl From<&CauseSource> for WhereSource {
    fn from(src: &CauseSource) -> Self {
        match src {
            CauseSource::Sql => WhereSource::Sql,
            CauseSource::Tantivy => WhereSource::Tantivy,
            CauseSource::Lance => WhereSource::Lance,
            CauseSource::Nucleus => WhereSource::Nucleus,
            CauseSource::Petgraph => WhereSource::Petgraph,
            CauseSource::Embedding => WhereSource::Embedding,
            CauseSource::External => WhereSource::External,
            CauseSource::Unknown => WhereSource::Unknown,
        }
    }
}

impl From<EntitySource> for WhereSource {
    fn from(src: EntitySource) -> Self {
        match src {
            EntitySource::Sql => WhereSource::Sql,
            EntitySource::Tantivy => WhereSource::Tantivy,
            EntitySource::Nucleus => WhereSource::Nucleus,
            EntitySource::Petgraph => WhereSource::Petgraph,
            EntitySource::Embedding => WhereSource::Embedding,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct WherePart {
    pub source: WhereSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_id: Option<String>,
}

/// How = outgoing edge / suggested next action.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct HowEdge {
    pub to_id: String,
    pub relation: String,
    /// Suggested follow-up link into this API (or elsewhere).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub href: Option<String>,
}

/// Attention list row: Why → Which → What → When → Where (no How).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct AttentionCard {
    pub why: WhyPart,
    pub which: WhichPart,
    pub what: WhatPart,
    pub when: WhenPart,
    #[serde(rename = "where")]
    pub where_: WherePart,
}

/// Full walk card for one entity, including How.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct EntityWalkCard {
    pub why: WhyPart,
    pub which: WhichPart,
    pub what: WhatPart,
    pub when: WhenPart,
    #[serde(rename = "where")]
    pub where_: WherePart,
    pub how: Vec<HowEdge>,
}

/// Similarity which-picker hit.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct WhichHit {
    pub id: String,
    pub score: f32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Embedding model used for the pick (e.g. `hash-384`).
    pub model: String,
}

#[derive(Debug, Deserialize)]
pub struct AttentionQuery {
    pub min_spin: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct WhichRequest {
    pub text: String,
    #[serde(default = "default_k")]
    pub k: usize,
}

fn default_k() -> usize {
    5
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AttentionListResponse {
    pub items: Vec<AttentionCard>,
    pub min_spin: f64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WhichResponse {
    pub hits: Vec<WhichHit>,
    pub query: String,
    pub k: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct OntologyResponse {
    pub ontology: Ontology,
    pub stats: KnowledgeGraphStats,
    pub live: bool,
}

// =============================================================================
// WhyWalk trait — query surface over runtime walk backends
// =============================================================================

/// Thin query surface over the knowledge / attention graph.
#[async_trait]
pub trait WhyWalk: Send + Sync {
    async fn attention(&self, min_spin: f64) -> Vec<AttentionCard>;
    async fn entity(&self, id: &str) -> Option<EntityWalkCard>;
    async fn which_similar(&self, text: &str, k: usize) -> Vec<WhichHit>;
}

#[derive(Clone)]
pub struct WhyState {
    pub walk: Arc<dyn WhyWalk>,
    pub live_graph: Option<SharedKnowledgeGraph>,
    pub rebuilder: Option<Arc<dyn KnowledgeRebuilder>>,
}

impl WhyState {
    pub fn new(walk: Arc<dyn WhyWalk>) -> Self {
        Self {
            walk,
            live_graph: None,
            rebuilder: None,
        }
    }

    pub fn with_live_graph(mut self, live_graph: SharedKnowledgeGraph) -> Self {
        self.live_graph = Some(live_graph);
        self
    }

    pub fn with_rebuilder(mut self, rebuilder: Arc<dyn KnowledgeRebuilder>) -> Self {
        self.rebuilder = Some(rebuilder);
        self
    }
}

// =============================================================================
// hash-384 helpers (deterministic L2-normalized 384-d, same idea as candle stub)
// =============================================================================

fn hash384(text: &str) -> Vec<f32> {
    embed_hash384(text)
}

fn cosine(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b.iter()).map(|(x, y)| x * y).sum()
}

fn where_from_cause(cause: &Option<Cause>) -> WherePart {
    match cause {
        Some(c) => WherePart {
            source: WhereSource::from(&c.source),
            source_id: c.source_id.clone(),
        },
        None => WherePart {
            source: WhereSource::Unknown,
            source_id: None,
        },
    }
}

fn where_from_entity(entity: &Entity) -> WherePart {
    match &entity.last_cause {
        Some(cause) => WherePart {
            source: WhereSource::from(&cause.source),
            source_id: cause.source_id.clone(),
        },
        None => WherePart {
            source: WhereSource::from(entity.source),
            source_id: Some(entity.id.clone()),
        },
    }
}

fn how_href(to_id: &str) -> String {
    format!("/api/why/entity/{}", to_id)
}

fn entity_label(entity: &Entity) -> Option<String> {
    entity
        .payload
        .get("label")
        .and_then(|value| value.as_str())
        .or_else(|| entity.payload.get("name").and_then(|value| value.as_str()))
        .map(str::to_string)
        .or_else(|| {
            if entity.label.is_empty() {
                None
            } else {
                Some(entity.label.clone())
            }
        })
}

fn entity_ontology_type(entity: &Entity) -> String {
    if let Some(value) = entity
        .payload
        .get("ontology_type")
        .and_then(|value| value.as_str())
    {
        return value.to_string();
    }

    match entity.source {
        EntitySource::Sql | EntitySource::Tantivy => entity.label.clone(),
        EntitySource::Nucleus => "atom".to_string(),
        EntitySource::Petgraph => entity
            .payload
            .get("labels")
            .and_then(|labels| labels.as_array())
            .and_then(|labels| labels.iter().find_map(|label| label.as_str()))
            .unwrap_or("node")
            .to_string(),
        EntitySource::Embedding => "embedding.record".to_string(),
    }
}

fn entity_when(entity: &Entity) -> i64 {
    entity.last_cause.as_ref().map(|cause| cause.at).unwrap_or(0)
}

fn knowledge_entity_to_attention(entity: &Entity) -> AttentionCard {
    AttentionCard {
        why: WhyPart {
            cause: entity.last_cause.clone(),
            spin: entity.spin.unwrap_or(0.0),
        },
        which: WhichPart {
            id: entity.id.clone(),
        },
        what: WhatPart {
            ontology_type: entity_ontology_type(entity),
            label: entity_label(entity),
            payload: entity.payload.clone(),
        },
        when: WhenPart {
            at: entity_when(entity),
        },
        where_: where_from_entity(entity),
    }
}

fn knowledge_entity_to_walk(entity: &Entity) -> EntityWalkCard {
    let base = knowledge_entity_to_attention(entity);
    let how = entity
        .edges
        .iter()
        .map(|edge| HowEdge {
            to_id: edge.to.clone(),
            relation: edge.relation.clone(),
            href: Some(how_href(&edge.to)),
        })
        .collect();
    EntityWalkCard {
        why: base.why,
        which: base.which,
        what: base.what,
        when: base.when,
        where_: base.where_,
        how,
    }
}

fn atom_to_attention(atom: &Atom) -> AttentionCard {
    let ontology_type = atom
        .metadata
        .get("ontology_type")
        .cloned()
        .unwrap_or_else(|| "nucleus.atom".to_string());
    let label = atom.metadata.get("label").cloned().or_else(|| {
        atom.nucleus
            .get("label")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    });
    AttentionCard {
        why: WhyPart {
            cause: atom.last_cause.clone(),
            spin: atom.spin,
        },
        which: WhichPart {
            id: atom.id.clone(),
        },
        what: WhatPart {
            ontology_type,
            label,
            payload: atom.nucleus.clone(),
        },
        when: WhenPart {
            at: atom
                .last_cause
                .as_ref()
                .map(|c| c.at)
                .unwrap_or(atom.last_updated),
        },
        where_: where_from_cause(&atom.last_cause),
    }
}

fn atom_to_entity(atom: &Atom) -> EntityWalkCard {
    let base = atom_to_attention(atom);
    let how = atom
        .electrons
        .iter()
        .map(|e| HowEdge {
            to_id: e.clone(),
            relation: "electron".to_string(),
            href: Some(how_href(e)),
        })
        .collect();
    EntityWalkCard {
        why: base.why,
        which: base.which,
        what: base.what,
        when: base.when,
        where_: base.where_,
        how,
    }
}

// =============================================================================
// FakeGraph — temporary in-memory WhyWalk for tests / until knowledge:: lands
// =============================================================================

#[derive(Clone, Debug)]
struct FakeEntity {
    id: String,
    spin: f64,
    cause: Option<Cause>,
    ontology_type: String,
    label: Option<String>,
    payload: serde_json::Value,
    when: i64,
    where_: WherePart,
    edges: Vec<(String, String)>, // (to_id, relation)
    text: String,                 // used for hash-384 which-picker
}

/// In-memory stub graph implementing [`WhyWalk`].
///
/// Keep `FakeGraph` constrained to route demos and focused unit tests.
#[derive(Clone)]
pub struct FakeGraph {
    entities: Arc<Vec<FakeEntity>>,
}

impl FakeGraph {
    pub fn empty() -> Self {
        Self {
            entities: Arc::new(Vec::new()),
        }
    }

    /// Seeded demo graph for router mount + unit tests.
    pub fn demo() -> Self {
        let now = chrono::Utc::now().timestamp();
        let entities = vec![
            FakeEntity {
                id: "order-42".to_string(),
                spin: 0.92,
                cause: Some(
                    Cause::new(CauseSource::Sql, "payment failed; fraud rule fired")
                        .with_source_id("orders.order_id=42"),
                ),
                ontology_type: "commerce.order".to_string(),
                label: Some("Order #42".to_string()),
                payload: serde_json::json!({"status": "failed", "amount": 199.0}),
                when: now,
                where_: WherePart {
                    source: WhereSource::Sql,
                    source_id: Some("orders".to_string()),
                },
                edges: vec![
                    ("payment-9".to_string(), "has_payment".to_string()),
                    ("customer-7".to_string(), "placed_by".to_string()),
                ],
                text: "order payment failed fraud".to_string(),
            },
            FakeEntity {
                id: "payment-9".to_string(),
                spin: 0.81,
                cause: Some(
                    Cause::new(CauseSource::Nucleus, "spin raised after chargeback signal")
                        .with_source_id("payment-9"),
                ),
                ontology_type: "commerce.payment".to_string(),
                label: Some("Payment #9".to_string()),
                payload: serde_json::json!({"method": "card", "state": "disputed"}),
                when: now - 10,
                where_: WherePart {
                    source: WhereSource::Nucleus,
                    source_id: Some("payment-9".to_string()),
                },
                edges: vec![("order-42".to_string(), "for_order".to_string())],
                text: "payment chargeback disputed card".to_string(),
            },
            FakeEntity {
                id: "customer-7".to_string(),
                spin: 0.15,
                cause: Some(Cause::new(
                    CauseSource::Tantivy,
                    "recent support note indexed",
                )),
                ontology_type: "crm.customer".to_string(),
                label: Some("Customer 7".to_string()),
                payload: serde_json::json!({"tier": "gold"}),
                when: now - 100,
                where_: WherePart {
                    source: WhereSource::Tantivy,
                    source_id: Some("notes/customer-7".to_string()),
                },
                edges: vec![],
                text: "customer gold support note".to_string(),
            },
            FakeEntity {
                id: "doc-embedding-1".to_string(),
                spin: 0.55,
                cause: Some(
                    Cause::new(CauseSource::Embedding, "nearest neighbor cluster alert")
                        .with_source_id(HASH384_MODEL),
                ),
                ontology_type: "doc.chunk".to_string(),
                label: Some("Policy chunk".to_string()),
                payload: serde_json::json!({"model": HASH384_MODEL}),
                when: now - 5,
                where_: WherePart {
                    source: WhereSource::Embedding,
                    source_id: Some(HASH384_MODEL.to_string()),
                },
                edges: vec![("order-42".to_string(), "mentions".to_string())],
                text: "fraud policy refund window".to_string(),
            },
        ];
        Self {
            entities: Arc::new(entities),
        }
    }

    fn to_attention(e: &FakeEntity) -> AttentionCard {
        AttentionCard {
            why: WhyPart {
                cause: e.cause.clone(),
                spin: e.spin,
            },
            which: WhichPart { id: e.id.clone() },
            what: WhatPart {
                ontology_type: e.ontology_type.clone(),
                label: e.label.clone(),
                payload: e.payload.clone(),
            },
            when: WhenPart { at: e.when },
            where_: e.where_.clone(),
        }
    }

    fn to_entity(e: &FakeEntity) -> EntityWalkCard {
        let base = Self::to_attention(e);
        let how = e
            .edges
            .iter()
            .map(|(to, rel)| HowEdge {
                to_id: to.clone(),
                relation: rel.clone(),
                href: Some(how_href(to)),
            })
            .collect();
        EntityWalkCard {
            why: base.why,
            which: base.which,
            what: base.what,
            when: base.when,
            where_: base.where_,
            how,
        }
    }
}

#[async_trait]
impl WhyWalk for FakeGraph {
    async fn attention(&self, min_spin: f64) -> Vec<AttentionCard> {
        let mut items: Vec<_> = self
            .entities
            .iter()
            .filter(|e| e.spin.abs() >= min_spin)
            .map(Self::to_attention)
            .collect();
        items.sort_by(|a, b| {
            b.why
                .spin
                .abs()
                .partial_cmp(&a.why.spin.abs())
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        items
    }

    async fn entity(&self, id: &str) -> Option<EntityWalkCard> {
        self.entities
            .iter()
            .find(|e| e.id == id)
            .map(Self::to_entity)
    }

    async fn which_similar(&self, text: &str, k: usize) -> Vec<WhichHit> {
        let q = hash384(text);
        let mut scored: Vec<_> = self
            .entities
            .iter()
            .map(|e| {
                let score = cosine(&q, &hash384(&e.text));
                WhichHit {
                    id: e.id.clone(),
                    score,
                    label: e.label.clone(),
                    model: HASH384_MODEL.to_string(),
                }
            })
            .collect();
        scored.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        scored.truncate(k.max(1));
        scored
    }
}

// =============================================================================
// NucleusWalk — live attention from Nucleus only
// =============================================================================

/// WhyWalk backed by [`NucleusSystem`] (high-spin atoms + electrons as How).
///
/// Kept as a thin bridge for Nucleus-only attention queues and tests.
pub struct NucleusWalk {
    nucleus: Arc<NucleusSystem>,
}

impl NucleusWalk {
    pub fn new(nucleus: Arc<NucleusSystem>) -> Self {
        Self { nucleus }
    }
}

// =============================================================================
// KnowledgeWalk — live Why queries over the projected knowledge graph
// =============================================================================

#[derive(Clone)]
pub struct KnowledgeWalk {
    graph: SharedKnowledgeGraph,
}

impl KnowledgeWalk {
    pub fn new(graph: SharedKnowledgeGraph) -> Self {
        Self { graph }
    }
}

#[async_trait]
impl WhyWalk for KnowledgeWalk {
    async fn attention(&self, min_spin: f64) -> Vec<AttentionCard> {
        self.graph
            .high_spin(min_spin)
            .await
            .into_iter()
            .map(|entity| knowledge_entity_to_attention(&entity))
            .collect()
    }

    async fn entity(&self, id: &str) -> Option<EntityWalkCard> {
        self.graph
            .entity(id)
            .await
            .map(|entity| knowledge_entity_to_walk(&entity))
    }

    async fn which_similar(&self, text: &str, k: usize) -> Vec<WhichHit> {
        let hits = self.graph.search(text, k.max(1)).await;
        let mut cards = Vec::with_capacity(hits.len());
        for hit in hits {
            let label = self
                .graph
                .entity(&hit.entity_id)
                .await
                .and_then(|entity| entity_label(&entity));
            cards.push(WhichHit {
                id: hit.entity_id,
                score: hit.score,
                label,
                model: HASH384_MODEL.to_string(),
            });
        }
        cards
    }
}

#[async_trait]
impl WhyWalk for NucleusWalk {
    async fn attention(&self, min_spin: f64) -> Vec<AttentionCard> {
        let mut items: Vec<_> = self
            .nucleus
            .get_high_spin(min_spin)
            .await
            .iter()
            .map(atom_to_attention)
            .collect();
        items.sort_by(|a, b| {
            b.why
                .spin
                .abs()
                .partial_cmp(&a.why.spin.abs())
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        items
    }

    async fn entity(&self, id: &str) -> Option<EntityWalkCard> {
        self.nucleus.get_atom(id).await.map(|a| atom_to_entity(&a))
    }

    async fn which_similar(&self, text: &str, k: usize) -> Vec<WhichHit> {
        // Nucleus-only fallback: hash-384 over atom id + payload.
        let q = hash384(text);
        let atoms = self.nucleus.list_atoms().await;
        let mut scored: Vec<_> = atoms
            .iter()
            .map(|a| {
                let blob = format!("{} {}", a.id, a.nucleus);
                let score = cosine(&q, &hash384(&blob));
                WhichHit {
                    id: a.id.clone(),
                    score,
                    label: a.metadata.get("label").cloned().or_else(|| {
                        a.nucleus
                            .get("label")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string())
                    }),
                    model: HASH384_MODEL.to_string(),
                }
            })
            .collect();
        scored.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        scored.truncate(k.max(1));
        scored
    }
}

// =============================================================================
// Routes
// =============================================================================

/// Mount under `/api/why`.
pub fn routes(state: WhyState) -> Router {
    Router::new()
        .route("/attention", get(attention_handler).post(attention_handler))
        .route("/entity/:id", get(entity_handler))
        .route("/which", post(which_handler))
        .route("/ontology", get(ontology_handler))
        .route("/rebuild", post(rebuild_handler))
        .layer(Extension(state))
}

/// Convenience: demo FakeGraph fallback router.
pub fn demo_routes() -> Router {
    routes(WhyState::new(Arc::new(FakeGraph::demo())))
}

/// Convenience: Nucleus-backed walk (live spin + last_cause).
pub fn nucleus_routes(nucleus: Arc<NucleusSystem>) -> Router {
    routes(WhyState::new(Arc::new(NucleusWalk::new(nucleus))))
}

async fn attention_handler(
    Extension(state): Extension<WhyState>,
    Query(params): Query<AttentionQuery>,
) -> impl IntoResponse {
    let min_spin = params.min_spin.unwrap_or(0.5);
    let items = state.walk.attention(min_spin).await;
    Json(AttentionListResponse { items, min_spin })
}

async fn entity_handler(
    Extension(state): Extension<WhyState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match state.walk.entity(&id).await {
        Some(card) => (StatusCode::OK, Json(serde_json::to_value(card).unwrap())).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "entity not found", "id": id})),
        )
            .into_response(),
    }
}

async fn which_handler(
    Extension(state): Extension<WhyState>,
    Json(req): Json<WhichRequest>,
) -> impl IntoResponse {
    let k = if req.k == 0 { 5 } else { req.k };
    let hits = state.walk.which_similar(&req.text, k).await;
    Json(WhichResponse {
        hits,
        query: req.text,
        k,
    })
}

async fn ontology_handler(Extension(state): Extension<WhyState>) -> impl IntoResponse {
    match &state.live_graph {
        Some(graph) => {
            let ontology = graph.ontology().await;
            let stats = graph.stats().await;
            Json(OntologyResponse {
                ontology,
                stats,
                live: true,
            })
        }
        None => Json(OntologyResponse {
            ontology: Ontology::default(),
            stats: KnowledgeGraphStats::default(),
            live: false,
        }),
    }
}

async fn rebuild_handler(Extension(state): Extension<WhyState>) -> impl IntoResponse {
    match &state.rebuilder {
        Some(rebuilder) => {
            let stats = rebuilder.rebuild().await;
            (StatusCode::OK, Json(stats)).into_response()
        }
        None => (
            StatusCode::NOT_IMPLEMENTED,
            Json(serde_json::json!({
                "error": "live knowledge rebuilder not configured"
            })),
        )
            .into_response(),
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn attention_list_returns_why_fields() {
        let walk = FakeGraph::demo();
        let items = walk.attention(0.5).await;
        assert!(!items.is_empty(), "expected high-spin attention items");
        for item in &items {
            assert!(
                item.why.spin.abs() >= 0.5,
                "spin below threshold: {}",
                item.why.spin
            );
            assert!(
                item.why.cause.is_some(),
                "Why.cause missing for {}",
                item.which.id
            );
            assert!(!item.which.id.is_empty());
            assert!(!item.what.ontology_type.is_empty());
            assert!(item.when.at > 0);
        }
        // Highest spin first
        assert_eq!(items[0].which.id, "order-42");
        assert!(items[0]
            .why
            .cause
            .as_ref()
            .unwrap()
            .reason
            .contains("fraud"));
    }

    #[tokio::test]
    async fn entity_card_includes_how_edges() {
        let walk = FakeGraph::demo();
        let card = walk
            .entity("order-42")
            .await
            .expect("order-42 should exist");
        assert_eq!(card.which.id, "order-42");
        assert!(card.why.cause.is_some());
        assert!(
            !card.how.is_empty(),
            "How edges required on entity walk card"
        );
        assert!(card.how.iter().any(|e| e.to_id == "payment-9"));
        assert!(card
            .how
            .iter()
            .all(|e| e.href.as_deref() == Some(how_href(&e.to_id).as_str())));
    }

    #[tokio::test]
    async fn which_picker_uses_hash384_model() {
        let walk = FakeGraph::demo();
        let hits = walk.which_similar("payment chargeback disputed", 3).await;
        assert_eq!(hits.len(), 3);
        assert!(hits.iter().all(|h| h.model == HASH384_MODEL));
        // Same text as payment-9 blob should rank it highly
        assert_eq!(hits[0].id, "payment-9");
    }

    #[tokio::test]
    async fn handlers_via_state_attention_and_entity() {
        let state = WhyState::new(Arc::new(FakeGraph::demo()));

        let list = attention_handler(
            Extension(state.clone()),
            Query(AttentionQuery {
                min_spin: Some(0.8),
            }),
        )
        .await;
        let bytes = axum::body::to_bytes(list.into_response().into_body(), usize::MAX)
            .await
            .unwrap();
        let AttentionListResponse { items, min_spin } =
            serde_json::from_slice(&bytes).unwrap();
        assert_eq!(min_spin, 0.8);
        assert!(!items.is_empty());
        assert!(items.iter().all(|i| i.why.cause.is_some()));

        let resp = entity_handler(Extension(state), Path("order-42".to_string())).await;
        let (status, body) = match resp.into_response().into_parts() {
            (parts, body) => {
                let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
                (parts.status, bytes)
            }
        };
        assert_eq!(status, StatusCode::OK);
        let card: EntityWalkCard = serde_json::from_slice(&body).unwrap();
        assert!(!card.how.is_empty());
        assert_eq!(card.why.spin, 0.92);
    }

    #[tokio::test]
    async fn nucleus_walk_exposes_cause_and_how() {
        let nucleus = Arc::new(NucleusSystem::new());
        nucleus
            .create_atom("a1", serde_json::json!({"label": "Alpha"}))
            .await;
        nucleus
            .create_atom("a2", serde_json::json!({"label": "Beta"}))
            .await;
        nucleus.add_electron("a1", "a2").await;
        nucleus
            .update_spin_with_cause(
                "a1",
                0.77,
                Some(Cause::new(CauseSource::External, "pager duty alert").with_source_id("pd-1")),
            )
            .await;

        let walk = NucleusWalk::new(nucleus);
        let items = walk.attention(0.5).await;
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].which.id, "a1");
        assert!(items[0].why.cause.is_some());
        assert_eq!(
            items[0].why.cause.as_ref().unwrap().source,
            CauseSource::External
        );

        let card = walk.entity("a1").await.unwrap();
        assert_eq!(card.how.len(), 1);
        assert_eq!(card.how[0].to_id, "a2");
        assert_eq!(card.how[0].relation, "electron");
    }

    #[tokio::test]
    async fn knowledge_walk_uses_projected_search_and_attention() {
        let graph = KnowledgeGraph::project(&KnowledgeSnapshot {
            tantivy_docs: vec![
                crate::knowledge::TantivyDocSnapshot {
                    index: "docs".to_string(),
                    doc_id: "pie".to_string(),
                    fields: serde_json::json!({"body": "warm apple pie with cinnamon crust"}),
                },
                crate::knowledge::TantivyDocSnapshot {
                    index: "docs".to_string(),
                    doc_id: "orbit".to_string(),
                    fields: serde_json::json!({"body": "orbital mechanics of a spacecraft trajectory"}),
                },
            ],
            atoms: vec![Atom {
                id: "alpha".to_string(),
                nucleus: serde_json::json!({"label": "Alpha"}),
                electrons: vec!["beta".to_string()],
                spin: 0.91,
                version: 1,
                last_updated: 111,
                metadata: std::collections::HashMap::new(),
                last_cause: Some(
                    Cause::new(CauseSource::Sql, "order row updated").with_source_id("orders:10"),
                ),
            }],
            ..KnowledgeSnapshot::default()
        });

        let walk = KnowledgeWalk::new(SharedKnowledgeGraph::new(graph));

        let items = walk.attention(0.5).await;
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].which.id, "nucleus:alpha");
        assert_eq!(items[0].why.cause.as_ref().unwrap().source, CauseSource::Sql);

        let entity = walk.entity("nucleus:alpha").await.unwrap();
        assert_eq!(entity.which.id, "nucleus:alpha");
        assert_eq!(entity.how.len(), 1);
        assert_eq!(entity.how[0].to_id, "nucleus:beta");

        let hits = walk.which_similar("apple pie cinnamon", 1).await;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, "tantivy:docs:pie");
        assert_eq!(hits[0].model, HASH384_MODEL);
    }

    #[tokio::test]
    async fn knowledge_walk_sees_shared_graph_refresh() {
        let shared = SharedKnowledgeGraph::new(KnowledgeGraph::project(&KnowledgeSnapshot {
            tantivy_docs: vec![crate::knowledge::TantivyDocSnapshot {
                index: "docs".to_string(),
                doc_id: "pie".to_string(),
                fields: serde_json::json!({"body": "warm apple pie with cinnamon crust"}),
            }],
            atoms: vec![Atom {
                id: "alpha".to_string(),
                nucleus: serde_json::json!({"label": "Alpha"}),
                electrons: vec![],
                spin: 0.91,
                version: 1,
                last_updated: 111,
                metadata: std::collections::HashMap::new(),
                last_cause: Some(
                    Cause::new(CauseSource::Sql, "order row updated").with_source_id("orders:10"),
                ),
            }],
            ..KnowledgeSnapshot::default()
        }));
        let walk = KnowledgeWalk::new(shared.clone());

        let before = walk.attention(0.5).await;
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].which.id, "nucleus:alpha");
        assert_eq!(walk.which_similar("apple pie cinnamon", 1).await[0].id, "tantivy:docs:pie");

        shared
            .replace(KnowledgeGraph::project(&KnowledgeSnapshot {
                tantivy_docs: vec![crate::knowledge::TantivyDocSnapshot {
                    index: "docs".to_string(),
                    doc_id: "orbit".to_string(),
                    fields: serde_json::json!({"body": "orbital mechanics of a spacecraft trajectory"}),
                }],
                atoms: vec![Atom {
                    id: "beta".to_string(),
                    nucleus: serde_json::json!({"label": "Beta"}),
                    electrons: vec![],
                    spin: 1.25,
                    version: 1,
                    last_updated: 222,
                    metadata: std::collections::HashMap::new(),
                    last_cause: Some(
                        Cause::new(CauseSource::Petgraph, "graph path changed")
                            .with_source_id("petgraph:alice"),
                    ),
                }],
                ..KnowledgeSnapshot::default()
            }))
            .await;

        let after = walk.attention(0.5).await;
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].which.id, "nucleus:beta");

        let hits = walk.which_similar("spacecraft trajectory", 1).await;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, "tantivy:docs:orbit");
        assert!(walk.entity("nucleus:alpha").await.is_none());
    }

    struct MockRebuilder {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        stats: RebuildStats,
    }

    #[async_trait]
    impl KnowledgeRebuilder for MockRebuilder {
        async fn rebuild(&self) -> RebuildStats {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.stats.clone()
        }
    }

    #[tokio::test]
    async fn ontology_endpoint_returns_live_ontology() {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;

        let shared = SharedKnowledgeGraph::new(KnowledgeGraph::project(&KnowledgeSnapshot {
            tantivy_docs: vec![crate::knowledge::TantivyDocSnapshot {
                index: "docs".to_string(),
                doc_id: "pie".to_string(),
                fields: serde_json::json!({"body": "warm apple pie"}),
            }],
            atoms: vec![Atom {
                id: "alpha".to_string(),
                nucleus: serde_json::json!({"label": "Alpha"}),
                electrons: vec!["beta".to_string()],
                spin: 0.9,
                version: 1,
                last_updated: 111,
                metadata: std::collections::HashMap::new(),
                last_cause: None,
            }],
            ..KnowledgeSnapshot::default()
        }));

        let state = WhyState::new(Arc::new(KnowledgeWalk::new(shared.clone())))
            .with_live_graph(shared);
        let app = routes(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/ontology")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let payload: OntologyResponse = serde_json::from_slice(&bytes).unwrap();
        assert!(payload.live);
        assert_eq!(payload.stats.entity_count, 2);
        assert_eq!(payload.stats.edge_count, 1);
        assert!(payload
            .ontology
            .entity_types
            .iter()
            .any(|t| t.name == "tantivy:docs"));
        assert!(payload
            .ontology
            .entity_types
            .iter()
            .any(|t| t.name == "atom"));
        assert!(payload
            .ontology
            .relations
            .iter()
            .any(|r| r.name == "electron"));
    }

    #[tokio::test]
    async fn rebuild_endpoint_invokes_rebuilder_and_returns_stats() {
        use axum::body::Body;
        use axum::http::{Method, Request};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tower::ServiceExt;

        let calls = Arc::new(AtomicUsize::new(0));
        let expected = RebuildStats {
            entity_count: 12,
            edge_count: 7,
            ontology_entity_types: 4,
            ontology_relations: 3,
            rebuilt_at: 1_700_000_000,
        };
        let rebuilder = Arc::new(MockRebuilder {
            calls: calls.clone(),
            stats: expected.clone(),
        });
        let state = WhyState::new(Arc::new(FakeGraph::demo())).with_rebuilder(rebuilder);
        let app = routes(state);

        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/rebuild")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let got: RebuildStats = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(got, expected);
    }

    #[tokio::test]
    async fn rebuild_endpoint_returns_501_without_rebuilder() {
        use axum::body::Body;
        use axum::http::{Method, Request};
        use tower::ServiceExt;

        let app = demo_routes();

        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/rebuild")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);

        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body["error"],
            serde_json::json!("live knowledge rebuilder not configured")
        );
    }
}
