//! Derived ontology and knowledge graph.
//!
//! SQL rows, Tantivy documents, Nucleus atoms, and petgraph nodes/edges stay
//! the sources of truth. [`KnowledgeGraph`] is an in-memory projection.
//! [`KnowledgeGraph::rebuild`] replaces that projection from a snapshot. This
//! module does not open a second database and does not define an on-disk format.
//!
//! # Embedding text
//!
//! An entity is embedded from one stable string: its label, then every string
//! in the JSON payload, joined with `\n`. Object keys are visited in
//! lexicographic order and arrays in index order. Numbers, booleans, and null
//! are omitted. The label is the SQL table, the Tantivy index name, the
//! Nucleus atom id, the petgraph node id, or the embedding record id.
//!
//! [`embed_hash384`] mixes that string with the same hash LCG as the Candle
//! provider (multiplier `6364136223846793005`): one feature for the raw text
//! and one for each lowercased alphanumeric token. The sum is L2-normalized
//! to 384 dimensions and stored as a normal embedding with model id
//! `hash-384`. Shared words rank closer under cosine. These vectors are
//! included in [`KnowledgeGraph::search`].

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::api::auto::schema::{ColumnInfo, IndexType, SpecialColumnType, TableSchema};
use crate::graph::{EdgeData, GraphDb, NodeData};
use crate::lineage::{EdgeType, LineageEdge, LineageManager, LineageNode, LineageNodeType};
use crate::nucleus::{Atom, Cause, NucleusSystem};

/// Model id for deterministic hash embeddings. These are normal embeddings.
pub const HASH_MODEL_ID: &str = "hash-384";
const PROVIDED_MODEL_ID: &str = "provided";

/// Width of a [`HASH_MODEL_ID`] vector.
pub const HASH_DIMENSIONS: usize = 384;

/// Same multiplier as `ai::providers::candle`.
const LCG_MULTIPLIER: u64 = 6_364_136_223_846_793_005;

/// Deterministic unit-length 384-d embedding for `text`.
///
/// The vector is a hash embedding, not a neural model. Identical text returns
/// identical coordinates. Overlapping words produce a higher cosine than
/// disjoint text because each token contributes the Candle LCG feature.
pub fn embed_hash384(text: &str) -> Vec<f32> {
    let mut accumulated = vec![0.0f32; HASH_DIMENSIONS];
    accumulate_feature(&mut accumulated, text);
    for token in tokenize(text) {
        accumulate_feature(&mut accumulated, &token);
    }
    l2_normalize(&mut accumulated);
    accumulated
}

/// Label plus payload strings, in the order documented at the module root.
pub fn embedding_text(label: &str, payload: &serde_json::Value) -> String {
    let mut parts = Vec::new();
    if !label.is_empty() {
        parts.push(label.to_string());
    }
    collect_text(payload, &mut parts);
    parts.join("\n")
}

fn tokenize(text: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    for ch in text.chars() {
        if ch.is_alphanumeric() {
            current.extend(ch.to_lowercase());
        } else if !current.is_empty() {
            tokens.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

fn accumulate_feature(accumulated: &mut [f32], feature: &str) {
    let mut hasher = DefaultHasher::new();
    feature.hash(&mut hasher);
    let seed = hasher.finish();
    for (index, slot) in accumulated.iter_mut().enumerate() {
        let mixed = seed.wrapping_add(index as u64).wrapping_mul(LCG_MULTIPLIER);
        let raw = (mixed as i64 as f32) / (i64::MAX as f32);
        *slot += raw;
    }
}

fn l2_normalize(vector: &mut [f32]) {
    let norm = vector.iter().map(|value| value * value).sum::<f32>().sqrt();
    if norm <= 1e-12 {
        vector.fill(0.0);
        if let Some(first) = vector.first_mut() {
            *first = 1.0;
        }
        return;
    }
    for value in vector.iter_mut() {
        *value /= norm;
    }
}

fn normalized(mut vector: Vec<f32>) -> Vec<f32> {
    l2_normalize(&mut vector);
    vector
}

fn collect_text(value: &serde_json::Value, parts: &mut Vec<String>) {
    match value {
        serde_json::Value::String(text) => {
            if !text.is_empty() {
                parts.push(text.clone());
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                collect_text(item, parts);
            }
        }
        serde_json::Value::Object(object) => {
            let mut keys: Vec<&String> = object.keys().collect();
            keys.sort();
            for key in keys {
                if let Some(child) = object.get(key) {
                    collect_text(child, parts);
                }
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}

fn cosine_similarity(left: &[f32], right: &[f32]) -> f32 {
    if left.len() != right.len() || left.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0f32;
    let mut left_norm = 0.0f32;
    let mut right_norm = 0.0f32;
    for (left_value, right_value) in left.iter().zip(right.iter()) {
        dot += left_value * right_value;
        left_norm += left_value * left_value;
        right_norm += right_value * right_value;
    }
    let denominator = left_norm.sqrt() * right_norm.sqrt();
    if denominator <= 1e-12 {
        0.0
    } else {
        dot / denominator
    }
}

/// Where a projected record came from. This is the entity's provenance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntitySource {
    Sql,
    Tantivy,
    Nucleus,
    Petgraph,
    Embedding,
}

impl EntitySource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sql => "sql",
            Self::Tantivy => "tantivy",
            Self::Nucleus => "nucleus",
            Self::Petgraph => "petgraph",
            Self::Embedding => "embedding",
        }
    }
}

/// Search or storage capability inferred from column or index metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    Vector,
    FullText,
    Geo,
    Time,
}

/// A hash or caller-supplied vector stored on an entity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Embedding {
    pub model_id: String,
    pub vector: Vec<f32>,
}

/// Directed edge stored on the source entity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EntityEdge {
    pub to: String,
    pub relation: String,
    pub source: EntitySource,
    pub properties: serde_json::Value,
}

/// One projected thing: a row, document, atom, graph node, or embedding.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Entity {
    pub id: String,
    pub source: EntitySource,
    pub label: String,
    pub payload: serde_json::Value,
    pub edges: Vec<EntityEdge>,
    pub embedding: Option<Embedding>,
    /// Nucleus spin. Higher means the atom needs attention now.
    pub spin: Option<f64>,
    /// Last Nucleus cause explaining why this entity needs attention now.
    pub last_cause: Option<Cause>,
}

impl Entity {
    fn projected(
        id: String,
        source: EntitySource,
        label: String,
        payload: serde_json::Value,
        spin: Option<f64>,
        last_cause: Option<Cause>,
    ) -> Self {
        let mut entity = Self {
            id,
            source,
            label,
            payload,
            edges: Vec::new(),
            embedding: None,
            spin,
            last_cause,
        };
        attach_hash_embedding(&mut entity);
        entity
    }
}

/// One similarity hit. `score` is cosine similarity in about `[-1, 1]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SimilarityHit {
    pub entity_id: String,
    pub source: EntitySource,
    pub score: f32,
}

/// Column inside an inferred entity type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OntologyProperty {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub capabilities: Vec<Capability>,
    pub sensitivity: Option<String>,
}

/// Table, graph label, or the Nucleus `atom` type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OntologyEntityType {
    pub name: String,
    pub source: EntitySource,
    pub properties: Vec<OntologyProperty>,
    pub capabilities: Vec<Capability>,
}

/// Foreign key, named schema relationship, Nucleus electron, or graph edge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OntologyRelation {
    pub name: String,
    pub from_type: String,
    pub to_type: String,
    pub source: EntitySource,
}

/// Concepts inferred from schemas and from edge kinds in the snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ontology {
    pub entity_types: Vec<OntologyEntityType>,
    pub relations: Vec<OntologyRelation>,
}

impl Ontology {
    pub fn infer(snapshot: &KnowledgeSnapshot) -> Self {
        infer_ontology(snapshot)
    }
}

/// Optional sensitivity label for a table column, supplied by the caller.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSensitivity {
    pub table: String,
    pub column: String,
    pub label: String,
}

/// One SQL row. `id` is the stable primary-key text the caller already resolved.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SqlRowSnapshot {
    pub table: String,
    pub id: String,
    pub row: serde_json::Value,
}

/// One Tantivy document, already read out of the index.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TantivyDocSnapshot {
    pub index: String,
    pub doc_id: String,
    pub fields: serde_json::Value,
}

/// One petgraph edge. Node ids match [`NodeData::id`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PetgraphEdgeSnapshot {
    pub from_id: String,
    pub to_id: String,
    pub data: EdgeData,
}

/// A standalone text or vector to project with source [`EntitySource::Embedding`].
///
/// When `vector` is set it is stored as given. Otherwise the module embeds
/// `text` with [`embed_hash384`] and model id [`HASH_MODEL_ID`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EmbeddingSnapshot {
    pub id: String,
    pub text: String,
    pub vector: Option<Vec<f32>>,
    pub model_id: Option<String>,
}

/// Plain inputs for a rebuild. Live systems are copied in; they are not owned here.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct KnowledgeSnapshot {
    pub schemas: Vec<TableSchema>,
    pub sensitivity: Vec<ColumnSensitivity>,
    pub sql_rows: Vec<SqlRowSnapshot>,
    pub tantivy_docs: Vec<TantivyDocSnapshot>,
    pub atoms: Vec<Atom>,
    pub graph_nodes: Vec<NodeData>,
    pub graph_edges: Vec<PetgraphEdgeSnapshot>,
    pub embeddings: Vec<EmbeddingSnapshot>,
    #[serde(default)]
    pub lineage_nodes: Vec<LineageNode>,
    #[serde(default)]
    pub lineage_edges: Vec<LineageEdge>,
}

impl KnowledgeSnapshot {
    /// Copy the current Nucleus working set. Does not subscribe or mutate it.
    pub async fn include_nucleus(&mut self, system: &NucleusSystem) {
        self.atoms = system.list_atoms().await;
    }

    /// Copy petgraph nodes and edges. Does not mutate the graph store.
    pub async fn include_graph(&mut self, graph: &GraphDb) {
        let (nodes, edges) = graph.dump_graph().await;
        self.graph_nodes = nodes;
        self.graph_edges = edges
            .into_iter()
            .map(|(from_id, to_id, data)| PetgraphEdgeSnapshot {
                from_id,
                to_id,
                data,
            })
            .collect();
    }

    /// Copy lineage nodes and edges. Does not mutate the lineage manager.
    pub async fn include_lineage(&mut self, lineage: &LineageManager) {
        let graph = lineage.get_graph().await;
        self.lineage_nodes = graph.nodes.into_values().collect();
        self.lineage_edges = graph.edges;
    }
}

/// Summary counts for a projected [`KnowledgeGraph`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KnowledgeGraphStats {
    pub entity_count: usize,
    pub edge_count: usize,
    pub ontology_entity_types: usize,
    pub ontology_relations: usize,
}

/// Summary counts and timestamp returned after rebuilding a live [`KnowledgeGraph`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebuildStats {
    pub entity_count: usize,
    pub edge_count: usize,
    pub ontology_entity_types: usize,
    pub ontology_relations: usize,
    pub rebuilt_at: i64,
}

/// Async trigger for rebuilding a mounted [`SharedKnowledgeGraph`] from live stores.
#[async_trait::async_trait]
pub trait KnowledgeRebuilder: Send + Sync {
    async fn rebuild(&self) -> RebuildStats;
}

/// Refreshable shared projection used by live Why routes.
///
/// Callers build a fresh [`KnowledgeGraph`] from the current SQL/Tantivy/Nucleus/
/// petgraph snapshot and then replace the mounted value atomically with
/// [`SharedKnowledgeGraph::replace`].
#[derive(Clone, Debug, Default)]
pub struct SharedKnowledgeGraph {
    inner: Arc<RwLock<KnowledgeGraph>>,
}

impl SharedKnowledgeGraph {
    pub fn new(graph: KnowledgeGraph) -> Self {
        Self {
            inner: Arc::new(RwLock::new(graph)),
        }
    }

    pub async fn replace(&self, graph: KnowledgeGraph) {
        *self.inner.write().await = graph;
    }

    pub async fn entity(&self, id: &str) -> Option<Entity> {
        self.inner.read().await.entity(id).cloned()
    }

    pub async fn search(&self, query: &str, k: usize) -> Vec<SimilarityHit> {
        self.inner.read().await.search(query, k)
    }

    pub async fn high_spin(&self, threshold: f64) -> Vec<Entity> {
        self.inner
            .read()
            .await
            .high_spin(threshold)
            .into_iter()
            .cloned()
            .collect()
    }

    pub async fn entity_count(&self) -> usize {
        self.inner.read().await.entity_count()
    }

    pub async fn edge_count(&self) -> usize {
        self.inner.read().await.edge_count()
    }

    pub async fn ontology(&self) -> Ontology {
        self.inner.read().await.ontology().clone()
    }

    pub async fn stats(&self) -> KnowledgeGraphStats {
        let guard = self.inner.read().await;
        let ontology = guard.ontology();
        KnowledgeGraphStats {
            entity_count: guard.entity_count(),
            edge_count: guard.edge_count(),
            ontology_entity_types: ontology.entity_types.len(),
            ontology_relations: ontology.relations.len(),
        }
    }
}

/// Coalesce bursts of invalidation signals into a single refresh callback.
///
/// Waits for a trigger on `trigger_rx`, drains any additional triggers arriving
/// within `debounce`, and then invokes `on_refresh` once for the whole burst.
/// Exits cleanly when all senders are dropped (still running a final refresh if
/// the channel closed during an active debounce window).
pub async fn run_debounced_refresh<F, Fut>(
    mut trigger_rx: tokio::sync::mpsc::Receiver<()>,
    debounce: std::time::Duration,
    mut on_refresh: F,
) where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    while trigger_rx.recv().await.is_some() {
        let mut closed = false;
        if !debounce.is_zero() {
            let sleep = tokio::time::sleep(debounce);
            tokio::pin!(sleep);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut sleep => break,
                    msg = trigger_rx.recv() => {
                        if msg.is_none() {
                            closed = true;
                            break;
                        }
                    }
                }
            }
        }
        while trigger_rx.try_recv().is_ok() {}
        on_refresh().await;
        if closed {
            break;
        }
    }
}

/// In-memory projection over one multi-model snapshot.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct KnowledgeGraph {
    entities: BTreeMap<String, Entity>,
    ontology: Ontology,
}

impl KnowledgeGraph {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a projection. Entity ids from a repeated snapshot replace earlier copies.
    pub fn project(snapshot: &KnowledgeSnapshot) -> Self {
        Self {
            entities: project_entities(snapshot),
            ontology: Ontology::infer(snapshot),
        }
    }

    /// Drop the previous projection and build a new one from `snapshot`.
    pub fn rebuild(&mut self, snapshot: &KnowledgeSnapshot) {
        *self = Self::project(snapshot);
    }

    /// Rebuild, filling Nucleus atoms and petgraph nodes from the live systems
    /// when those arguments are present. Passed systems replace the matching
    /// snapshot fields. Neither system is modified.
    pub async fn rebuild_from(
        &mut self,
        mut snapshot: KnowledgeSnapshot,
        nucleus: Option<&NucleusSystem>,
        graph: Option<&GraphDb>,
    ) {
        if let Some(nucleus) = nucleus {
            snapshot.include_nucleus(nucleus).await;
        }
        if let Some(graph) = graph {
            snapshot.include_graph(graph).await;
        }
        self.rebuild(&snapshot);
    }

    pub fn entity(&self, id: &str) -> Option<&Entity> {
        self.entities.get(id)
    }

    pub fn entities(&self) -> impl Iterator<Item = &Entity> {
        self.entities.values()
    }

    pub fn entity_count(&self) -> usize {
        self.entities.len()
    }

    pub fn edge_count(&self) -> usize {
        self.entities
            .values()
            .map(|entity| entity.edges.len())
            .sum()
    }

    /// Flat copy of every entity edge, including the source entity id.
    pub fn edges(&self) -> Vec<(String, EntityEdge)> {
        let mut edges = Vec::new();
        for (id, entity) in &self.entities {
            for edge in &entity.edges {
                edges.push((id.clone(), edge.clone()));
            }
        }
        edges
    }

    pub fn ontology(&self) -> &Ontology {
        &self.ontology
    }

    /// Embed `query` with hash-384 and return the closest stored hash-384 vectors.
    pub fn search(&self, query: &str, k: usize) -> Vec<SimilarityHit> {
        if k == 0 {
            return Vec::new();
        }
        let query_vector = embed_hash384(query);
        let mut hits = Vec::new();
        for entity in self.entities.values() {
            let Some(embedding) = &entity.embedding else {
                continue;
            };
            if embedding.model_id != HASH_MODEL_ID || embedding.vector.len() != HASH_DIMENSIONS {
                continue;
            }
            let score = cosine_similarity(&query_vector, &embedding.vector);
            if !score.is_finite() {
                continue;
            }
            hits.push(SimilarityHit {
                entity_id: entity.id.clone(),
                source: entity.source,
                score,
            });
        }
        hits.sort_by(|left, right| {
            right
                .score
                .partial_cmp(&left.score)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| left.entity_id.cmp(&right.entity_id))
        });
        hits.truncate(k);
        hits
    }

    /// Nucleus-sourced entities whose spin is at least `threshold`.
    ///
    /// Higher spin is ordered first. Rows, documents, and petgraph nodes are
    /// omitted even when the threshold is low.
    pub fn high_spin(&self, threshold: f64) -> Vec<&Entity> {
        let mut matched: Vec<&Entity> = self
            .entities
            .values()
            .filter(|entity| {
                entity.source == EntitySource::Nucleus
                    && entity
                        .spin
                        .is_some_and(|spin| spin.is_finite() && spin >= threshold)
            })
            .collect();
        matched.sort_by(|left, right| {
            let left_spin = left.spin.unwrap_or(f64::NEG_INFINITY);
            let right_spin = right.spin.unwrap_or(f64::NEG_INFINITY);
            right_spin
                .partial_cmp(&left_spin)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| left.id.cmp(&right.id))
        });
        matched
    }
}

fn attach_hash_embedding(entity: &mut Entity) {
    let text = embedding_text(&entity.label, &entity.payload);
    entity.embedding = Some(Embedding {
        model_id: HASH_MODEL_ID.to_string(),
        vector: embed_hash384(&text),
    });
}

fn project_entities(snapshot: &KnowledgeSnapshot) -> BTreeMap<String, Entity> {
    let mut entities = BTreeMap::new();
    project_sql(&mut entities, snapshot);
    project_tantivy(&mut entities, snapshot);
    project_nucleus(&mut entities, snapshot);
    project_petgraph(&mut entities, snapshot);
    project_embeddings(&mut entities, snapshot);
    project_lineage(&mut entities, snapshot);
    link_cross_store_edges(&mut entities, snapshot);
    entities
}

fn resolve_entity_target(entities: &BTreeMap<String, Entity>, raw_id: &str) -> Option<String> {
    if raw_id.is_empty() {
        return None;
    }
    if entities.contains_key(raw_id) {
        return Some(raw_id.to_string());
    }
    for prefix in ["sql:", "tantivy:", "petgraph:", "embedding:", "nucleus:"] {
        let candidate = format!("{prefix}{raw_id}");
        if entities.contains_key(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn link_cross_store_edges(
    entities: &mut BTreeMap<String, Entity>,
    _snapshot: &KnowledgeSnapshot,
) {
    let mut pending: Vec<(String, EntityEdge)> = Vec::new();

    for (entity_id, entity) in entities.iter() {
        match entity.source {
            EntitySource::Nucleus => {
                if let Some(cause) = &entity.last_cause {
                    if let Some(source_id) = cause.source_id.as_deref() {
                        if let Some(target_id) = resolve_entity_target(entities, source_id) {
                            if target_id != *entity_id {
                                pending.push((
                                    entity_id.clone(),
                                    EntityEdge {
                                        to: target_id,
                                        relation: "caused_by".to_string(),
                                        source: EntitySource::Nucleus,
                                        properties: serde_json::json!({
                                            "cause_source": cause.source,
                                        }),
                                    },
                                ));
                            }
                        }
                    }
                }

                for field in ["entity_id", "source_entity"] {
                    if let Some(raw_ref) = entity
                        .payload
                        .get(field)
                        .and_then(|value| value.as_str())
                    {
                        if let Some(target_id) = resolve_entity_target(entities, raw_ref) {
                            if target_id != *entity_id {
                                pending.push((
                                    entity_id.clone(),
                                    EntityEdge {
                                        to: target_id,
                                        relation: "references".to_string(),
                                        source: EntitySource::Nucleus,
                                        properties: serde_json::json!({ "field": field }),
                                    },
                                ));
                            }
                        }
                    }
                }
            }
            EntitySource::Sql => {
                if let Some((table, _row)) = entity_id
                    .strip_prefix("sql:")
                    .and_then(|rest| rest.split_once(':'))
                {
                    let lineage_id = format!("lineage:{table}");
                    if entities.contains_key(&lineage_id) {
                        pending.push((
                            entity_id.clone(),
                            EntityEdge {
                                to: lineage_id,
                                relation: "in_table_lineage".to_string(),
                                source: EntitySource::Sql,
                                properties: serde_json::json!({ "kind": "lineage" }),
                            },
                        ));
                    }
                }
            }
            EntitySource::Embedding => {
                if let Some(rest) = entity_id.strip_prefix("embedding:lance:") {
                    if rest.contains(':') {
                        let sql_id = format!("sql:{rest}");
                        if entities.contains_key(&sql_id) {
                            pending.push((
                                entity_id.clone(),
                                EntityEdge {
                                    to: sql_id.clone(),
                                    relation: "vector_of".to_string(),
                                    source: EntitySource::Embedding,
                                    properties: serde_json::json!({}),
                                },
                            ));
                            pending.push((
                                sql_id,
                                EntityEdge {
                                    to: entity_id.clone(),
                                    relation: "has_embedding".to_string(),
                                    source: EntitySource::Sql,
                                    properties: serde_json::json!({}),
                                },
                            ));
                        }
                    }
                }
            }
            _ => {}
        }
    }

    for (from_id, edge) in pending {
        if let Some(entity) = entities.get_mut(&from_id) {
            push_edge(entity, edge);
        }
    }
}

fn project_sql(entities: &mut BTreeMap<String, Entity>, snapshot: &KnowledgeSnapshot) {
    let rows = last_wins(&snapshot.sql_rows, |row| {
        (row.table.clone(), row.id.clone())
    });
    for row in &rows {
        let entity = Entity::projected(
            format!("sql:{}:{}", row.table, row.id),
            EntitySource::Sql,
            row.table.clone(),
            row.row.clone(),
            None,
            None,
        );
        entities.insert(entity.id.clone(), entity);
    }
    for row in &rows {
        let id = format!("sql:{}:{}", row.table, row.id);
        let Some(schema) = snapshot
            .schemas
            .iter()
            .find(|schema| schema.table_name == row.table)
        else {
            continue;
        };
        let Some(entity) = entities.get_mut(&id) else {
            continue;
        };
        for foreign_key in &schema.foreign_keys {
            if let Some(to) =
                sql_target(&row.row, &foreign_key.column, &foreign_key.referenced_table)
            {
                push_edge(
                    entity,
                    EntityEdge {
                        to,
                        relation: foreign_key.column.clone(),
                        source: EntitySource::Sql,
                        properties: serde_json::json!({
                            "referenced_table": foreign_key.referenced_table,
                            "referenced_column": foreign_key.referenced_column,
                        }),
                    },
                );
            }
        }
        for relationship in &schema.relationships {
            if let Some(to) = sql_target(
                &row.row,
                &relationship.local_column,
                &relationship.related_table,
            ) {
                push_edge(
                    entity,
                    EntityEdge {
                        to,
                        relation: relationship.name.clone(),
                        source: EntitySource::Sql,
                        properties: serde_json::json!({
                            "local_column": relationship.local_column,
                            "foreign_column": relationship.foreign_column,
                        }),
                    },
                );
            }
        }
    }
}

fn project_tantivy(entities: &mut BTreeMap<String, Entity>, snapshot: &KnowledgeSnapshot) {
    let docs = last_wins(&snapshot.tantivy_docs, |doc| {
        (doc.index.clone(), doc.doc_id.clone())
    });
    for doc in docs {
        let entity = Entity::projected(
            format!("tantivy:{}:{}", doc.index, doc.doc_id),
            EntitySource::Tantivy,
            doc.index.clone(),
            doc.fields.clone(),
            None,
            None,
        );
        entities.insert(entity.id.clone(), entity);
    }
}

fn nucleus_entity_payload(atom: &Atom) -> serde_json::Value {
    let serde_json::Value::Object(mut map) = atom.nucleus.clone() else {
        return serde_json::json!({
            "nucleus": atom.nucleus,
            "spin": atom.spin,
            "last_cause": atom.last_cause,
        });
    };
    map.insert("spin".to_string(), serde_json::json!(atom.spin));
    if let Some(cause) = &atom.last_cause {
        if let Ok(cause_value) = serde_json::to_value(cause) {
            map.insert("last_cause".to_string(), cause_value);
        }
    }
    serde_json::Value::Object(map)
}

fn project_nucleus(entities: &mut BTreeMap<String, Entity>, snapshot: &KnowledgeSnapshot) {
    let atoms = last_wins(&snapshot.atoms, |atom| atom.id.clone());
    for atom in &atoms {
        let entity = Entity::projected(
            format!("nucleus:{}", atom.id),
            EntitySource::Nucleus,
            atom.id.clone(),
            nucleus_entity_payload(atom),
            Some(atom.spin),
            atom.last_cause.clone(),
        );
        entities.insert(entity.id.clone(), entity);
    }
    for atom in &atoms {
        let id = format!("nucleus:{}", atom.id);
        let Some(entity) = entities.get_mut(&id) else {
            continue;
        };
        for electron in &atom.electrons {
            push_edge(
                entity,
                EntityEdge {
                    to: format!("nucleus:{electron}"),
                    relation: "electron".to_string(),
                    source: EntitySource::Nucleus,
                    properties: serde_json::json!({}),
                },
            );
        }
    }
}

fn project_petgraph(entities: &mut BTreeMap<String, Entity>, snapshot: &KnowledgeSnapshot) {
    let nodes = last_wins(&snapshot.graph_nodes, |node| node.id.clone());
    for node in &nodes {
        let payload = serde_json::json!({
            "labels": node.labels,
            "properties": properties_value(&node.properties),
        });
        let entity = Entity::projected(
            format!("petgraph:{}", node.id),
            EntitySource::Petgraph,
            node.id.clone(),
            payload,
            None,
            None,
        );
        entities.insert(entity.id.clone(), entity);
    }
    for edge in &snapshot.graph_edges {
        ensure_petgraph_stub(entities, &edge.from_id);
        ensure_petgraph_stub(entities, &edge.to_id);
        let from = format!("petgraph:{}", edge.from_id);
        let relation = if edge.data.relationship_type.is_empty() {
            "edge".to_string()
        } else {
            edge.data.relationship_type.clone()
        };
        if let Some(entity) = entities.get_mut(&from) {
            push_edge(
                entity,
                EntityEdge {
                    to: format!("petgraph:{}", edge.to_id),
                    relation,
                    source: EntitySource::Petgraph,
                    properties: properties_value(&edge.data.properties),
                },
            );
        }
    }
}

fn ensure_petgraph_stub(entities: &mut BTreeMap<String, Entity>, node_id: &str) {
    let id = format!("petgraph:{node_id}");
    if entities.contains_key(&id) {
        return;
    }
    let entity = Entity::projected(
        id.clone(),
        EntitySource::Petgraph,
        node_id.to_string(),
        serde_json::json!({}),
        None,
        None,
    );
    entities.insert(id, entity);
}

fn lineage_node_type_str(node_type: &LineageNodeType) -> &'static str {
    match node_type {
        LineageNodeType::Table => "table",
        LineageNodeType::Column => "column",
        LineageNodeType::View => "view",
        LineageNodeType::Query => "query",
        LineageNodeType::Pipeline => "pipeline",
        LineageNodeType::ExternalSource => "external_source",
    }
}

fn lineage_edge_type_str(edge_type: &EdgeType) -> &'static str {
    match edge_type {
        EdgeType::DependsOn => "depends_on",
        EdgeType::DerivedFrom => "derived_from",
        EdgeType::Transforms => "transforms",
        EdgeType::Joins => "joins",
        EdgeType::Filters => "filters",
    }
}

fn string_map_value(map: &HashMap<String, String>) -> serde_json::Value {
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    let mut object = serde_json::Map::new();
    for key in keys {
        if let Some(value) = map.get(key) {
            object.insert(key.clone(), serde_json::Value::String(value.clone()));
        }
    }
    serde_json::Value::Object(object)
}

fn project_lineage(entities: &mut BTreeMap<String, Entity>, snapshot: &KnowledgeSnapshot) {
    let nodes = last_wins(&snapshot.lineage_nodes, |node| node.id.clone());
    for node in &nodes {
        let payload = serde_json::json!({
            "kind": "lineage",
            "node_type": lineage_node_type_str(&node.node_type),
            "metadata": string_map_value(&node.metadata),
        });
        let entity = Entity::projected(
            format!("lineage:{}", node.id),
            EntitySource::Sql,
            node.name.clone(),
            payload,
            None,
            None,
        );
        entities.insert(entity.id.clone(), entity);
    }
    for edge in &snapshot.lineage_edges {
        ensure_lineage_stub(entities, &edge.source_id);
        ensure_lineage_stub(entities, &edge.target_id);
        let from = format!("lineage:{}", edge.source_id);
        let relation = lineage_edge_type_str(&edge.edge_type).to_string();
        if let Some(entity) = entities.get_mut(&from) {
            push_edge(
                entity,
                EntityEdge {
                    to: format!("lineage:{}", edge.target_id),
                    relation,
                    source: EntitySource::Sql,
                    properties: serde_json::json!({
                        "transformation": edge.transformation,
                        "kind": "lineage",
                    }),
                },
            );
        }
    }
}

fn ensure_lineage_stub(entities: &mut BTreeMap<String, Entity>, node_id: &str) {
    let id = format!("lineage:{node_id}");
    if entities.contains_key(&id) {
        return;
    }
    let entity = Entity::projected(
        id.clone(),
        EntitySource::Sql,
        node_id.to_string(),
        serde_json::json!({ "kind": "lineage" }),
        None,
        None,
    );
    entities.insert(id, entity);
}

fn project_embeddings(entities: &mut BTreeMap<String, Entity>, snapshot: &KnowledgeSnapshot) {
    let records = last_wins(&snapshot.embeddings, |record| record.id.clone());
    for record in records {
        let mut entity = Entity {
            id: format!("embedding:{}", record.id),
            source: EntitySource::Embedding,
            label: record.id.clone(),
            payload: serde_json::Value::String(record.text.clone()),
            edges: Vec::new(),
            embedding: None,
            spin: None,
            last_cause: None,
        };
        if let Some(vector) = &record.vector {
            entity.embedding = Some(Embedding {
                model_id: record
                    .model_id
                    .clone()
                    .unwrap_or_else(|| PROVIDED_MODEL_ID.to_string()),
                vector: normalized(vector.clone()),
            });
        } else {
            attach_hash_embedding(&mut entity);
        }
        entities.insert(entity.id.clone(), entity);
    }
}

fn push_edge(entity: &mut Entity, edge: EntityEdge) {
    let duplicate = entity.edges.iter().any(|existing| {
        existing.to == edge.to
            && existing.relation == edge.relation
            && existing.source == edge.source
    });
    if !duplicate {
        entity.edges.push(edge);
    }
}

fn sql_target(row: &serde_json::Value, column: &str, table: &str) -> Option<String> {
    let value = row.get(column)?;
    if value.is_null() {
        return None;
    }
    Some(format!("sql:{table}:{}", value_key(value)))
}

fn value_key(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Number(number) => number.to_string(),
        serde_json::Value::Bool(flag) => flag.to_string(),
        serde_json::Value::Null => "null".to_string(),
        other => other.to_string(),
    }
}

fn properties_value(properties: &HashMap<String, serde_json::Value>) -> serde_json::Value {
    let mut keys: Vec<&String> = properties.keys().collect();
    keys.sort();
    let mut object = serde_json::Map::new();
    for key in keys {
        if let Some(value) = properties.get(key) {
            object.insert(key.clone(), value.clone());
        }
    }
    serde_json::Value::Object(object)
}

fn last_wins<T, K, F>(items: &[T], mut key: F) -> Vec<&T>
where
    K: Ord,
    F: FnMut(&T) -> K,
{
    let mut chosen: BTreeMap<K, usize> = BTreeMap::new();
    for (index, item) in items.iter().enumerate() {
        chosen.insert(key(item), index);
    }
    let mut positions: Vec<usize> = chosen.into_values().collect();
    positions.sort_unstable();
    positions.into_iter().map(|index| &items[index]).collect()
}

fn infer_ontology(snapshot: &KnowledgeSnapshot) -> Ontology {
    let sensitivity = sensitivity_index(&snapshot.sensitivity);
    let mut types = BTreeMap::new();
    for schema in &snapshot.schemas {
        types.insert(
            schema.table_name.clone(),
            schema_entity_type(schema, &sensitivity),
        );
    }
    add_tantivy_types(&mut types, &snapshot.tantivy_docs);
    add_embedding_types(&mut types, &snapshot.embeddings);
    add_graph_types(&mut types, &snapshot.graph_nodes);
    if !snapshot.atoms.is_empty() {
        types
            .entry("atom".to_string())
            .or_insert_with(|| OntologyEntityType {
                name: "atom".to_string(),
                source: EntitySource::Nucleus,
                properties: Vec::new(),
                capabilities: Vec::new(),
            });
    }
    if !snapshot.lineage_nodes.is_empty() || !snapshot.lineage_edges.is_empty() {
        types
            .entry("lineage_node".to_string())
            .or_insert_with(|| OntologyEntityType {
                name: "lineage_node".to_string(),
                source: EntitySource::Sql,
                properties: Vec::new(),
                capabilities: Vec::new(),
            });
    }

    let mut relations = Vec::new();
    for schema in &snapshot.schemas {
        for foreign_key in &schema.foreign_keys {
            push_relation(
                &mut relations,
                OntologyRelation {
                    name: foreign_key.column.clone(),
                    from_type: schema.table_name.clone(),
                    to_type: foreign_key.referenced_table.clone(),
                    source: EntitySource::Sql,
                },
            );
        }
        for relationship in &schema.relationships {
            push_relation(
                &mut relations,
                OntologyRelation {
                    name: relationship.name.clone(),
                    from_type: schema.table_name.clone(),
                    to_type: relationship.related_table.clone(),
                    source: EntitySource::Sql,
                },
            );
        }
    }
    if snapshot.atoms.iter().any(|atom| !atom.electrons.is_empty()) {
        push_relation(
            &mut relations,
            OntologyRelation {
                name: "electron".to_string(),
                from_type: "atom".to_string(),
                to_type: "atom".to_string(),
                source: EntitySource::Nucleus,
            },
        );
    }
    for edge in &snapshot.graph_edges {
        let name = if edge.data.relationship_type.is_empty() {
            "edge".to_string()
        } else {
            edge.data.relationship_type.clone()
        };
        push_relation(
            &mut relations,
            OntologyRelation {
                name,
                from_type: endpoint_type(&snapshot.graph_nodes, &edge.from_id),
                to_type: endpoint_type(&snapshot.graph_nodes, &edge.to_id),
                source: EntitySource::Petgraph,
            },
        );
    }
    for edge in &snapshot.lineage_edges {
        push_relation(
            &mut relations,
            OntologyRelation {
                name: lineage_edge_type_str(&edge.edge_type).to_string(),
                from_type: "lineage_node".to_string(),
                to_type: "lineage_node".to_string(),
                source: EntitySource::Sql,
            },
        );
    }

    for entity_type in types.values_mut() {
        entity_type
            .properties
            .sort_by(|left, right| left.name.cmp(&right.name));
        entity_type.capabilities.sort();
        for property in &mut entity_type.properties {
            property.capabilities.sort();
        }
    }
    relations.sort_by(|left, right| {
        (&left.source, &left.from_type, &left.name, &left.to_type).cmp(&(
            &right.source,
            &right.from_type,
            &right.name,
            &right.to_type,
        ))
    });

    Ontology {
        entity_types: types.into_values().collect(),
        relations,
    }
}

fn sensitivity_index(items: &[ColumnSensitivity]) -> HashMap<(String, String), String> {
    let mut index = HashMap::new();
    for item in items {
        index.insert(
            (item.table.clone(), item.column.clone()),
            item.label.clone(),
        );
    }
    index
}

fn schema_entity_type(
    schema: &TableSchema,
    sensitivity: &HashMap<(String, String), String>,
) -> OntologyEntityType {
    let mut properties = Vec::new();
    for column in &schema.columns {
        properties.push(OntologyProperty {
            name: column.name.clone(),
            data_type: column.data_type.clone(),
            nullable: column.nullable,
            capabilities: column_capabilities(column),
            sensitivity: sensitivity
                .get(&(schema.table_name.clone(), column.name.clone()))
                .cloned(),
        });
    }

    let mut capabilities = Vec::new();
    for index in &schema.indexes {
        let Some(capability) = index_capability(&index.index_type) else {
            continue;
        };
        push_capability(&mut capabilities, capability);
        for column_name in &index.columns {
            if let Some(property) = properties
                .iter_mut()
                .find(|property| property.name == *column_name)
            {
                push_capability(&mut property.capabilities, capability);
            }
        }
    }
    for property in &properties {
        for capability in &property.capabilities {
            push_capability(&mut capabilities, *capability);
        }
    }

    OntologyEntityType {
        name: schema.table_name.clone(),
        source: EntitySource::Sql,
        properties,
        capabilities,
    }
}

fn column_capabilities(column: &ColumnInfo) -> Vec<Capability> {
    let mut capabilities = Vec::new();
    if let Some(special) = &column.special_type {
        match special {
            SpecialColumnType::Vector { .. } => capabilities.push(Capability::Vector),
            SpecialColumnType::FullText => capabilities.push(Capability::FullText),
            SpecialColumnType::Geography => capabilities.push(Capability::Geo),
            SpecialColumnType::TimeSeries => capabilities.push(Capability::Time),
            SpecialColumnType::Json | SpecialColumnType::Array { .. } => {}
        }
    }
    // Same time types `TableSchema::timeseries_columns` already treats as time metadata.
    if is_time_data_type(&column.data_type) {
        push_capability(&mut capabilities, Capability::Time);
    }
    capabilities
}

fn is_time_data_type(data_type: &str) -> bool {
    matches!(
        data_type.to_ascii_lowercase().as_str(),
        "timestamp" | "timestamptz" | "date" | "time"
    )
}

fn index_capability(index_type: &IndexType) -> Option<Capability> {
    match index_type {
        IndexType::Vector => Some(Capability::Vector),
        IndexType::FullText => Some(Capability::FullText),
        IndexType::Spatial => Some(Capability::Geo),
        IndexType::BTree | IndexType::Hash => None,
    }
}

fn add_graph_types(types: &mut BTreeMap<String, OntologyEntityType>, nodes: &[NodeData]) {
    for node in nodes {
        let labels: Vec<&str> = if node.labels.is_empty() {
            vec!["node"]
        } else {
            node.labels
                .iter()
                .filter(|label| !label.is_empty())
                .map(String::as_str)
                .collect()
        };
        let labels = if labels.is_empty() {
            vec!["node"]
        } else {
            labels
        };
        for label in labels {
            match types.get(label).map(|entity_type| entity_type.source) {
                Some(source) if source != EntitySource::Petgraph => continue,
                _ => {}
            }
            let entity_type =
                types
                    .entry(label.to_string())
                    .or_insert_with(|| OntologyEntityType {
                        name: label.to_string(),
                        source: EntitySource::Petgraph,
                        properties: Vec::new(),
                        capabilities: Vec::new(),
                    });
            for (key, value) in &node.properties {
                if entity_type
                    .properties
                    .iter()
                    .any(|property| property.name == *key)
                {
                    continue;
                }
                entity_type.properties.push(OntologyProperty {
                    name: key.clone(),
                    data_type: json_type_name(value).to_string(),
                    nullable: true,
                    capabilities: Vec::new(),
                    sensitivity: None,
                });
            }
        }
    }
}

fn add_tantivy_types(
    types: &mut BTreeMap<String, OntologyEntityType>,
    docs: &[TantivyDocSnapshot],
) {
    for doc in docs {
        let type_name = format!("tantivy:{}", doc.index);
        let entity_type = types
            .entry(type_name.clone())
            .or_insert_with(|| OntologyEntityType {
                name: type_name,
                source: EntitySource::Tantivy,
                properties: Vec::new(),
                capabilities: vec![Capability::FullText],
            });
        push_capability(&mut entity_type.capabilities, Capability::FullText);
        add_json_properties(&mut entity_type.properties, &doc.fields);
    }
}

fn add_embedding_types(
    types: &mut BTreeMap<String, OntologyEntityType>,
    embeddings: &[EmbeddingSnapshot],
) {
    if embeddings.is_empty() {
        return;
    }
    let entity_type = types
        .entry("embedding:record".to_string())
        .or_insert_with(|| OntologyEntityType {
            name: "embedding:record".to_string(),
            source: EntitySource::Embedding,
            properties: Vec::new(),
            capabilities: vec![Capability::Vector],
        });
    push_capability(&mut entity_type.capabilities, Capability::Vector);
    ensure_property(
        &mut entity_type.properties,
        OntologyProperty {
            name: "text".to_string(),
            data_type: "string".to_string(),
            nullable: false,
            capabilities: vec![Capability::FullText],
            sensitivity: None,
        },
    );
    ensure_property(
        &mut entity_type.properties,
        OntologyProperty {
            name: "model_id".to_string(),
            data_type: "string".to_string(),
            nullable: true,
            capabilities: Vec::new(),
            sensitivity: None,
        },
    );
    ensure_property(
        &mut entity_type.properties,
        OntologyProperty {
            name: "vector".to_string(),
            data_type: "array".to_string(),
            nullable: true,
            capabilities: vec![Capability::Vector],
            sensitivity: None,
        },
    );
}

fn add_json_properties(properties: &mut Vec<OntologyProperty>, value: &serde_json::Value) {
    match value {
        serde_json::Value::Object(object) => {
            let mut keys: Vec<&String> = object.keys().collect();
            keys.sort();
            for key in keys {
                let Some(child) = object.get(key) else {
                    continue;
                };
                let mut capabilities = Vec::new();
                if matches!(child, serde_json::Value::String(_)) {
                    capabilities.push(Capability::FullText);
                }
                ensure_property(
                    properties,
                    OntologyProperty {
                        name: key.clone(),
                        data_type: json_type_name(child).to_string(),
                        nullable: true,
                        capabilities,
                        sensitivity: None,
                    },
                );
            }
        }
        other => ensure_property(
            properties,
            OntologyProperty {
                name: "value".to_string(),
                data_type: json_type_name(other).to_string(),
                nullable: false,
                capabilities: Vec::new(),
                sensitivity: None,
            },
        ),
    }
}

fn ensure_property(properties: &mut Vec<OntologyProperty>, property: OntologyProperty) {
    if properties.iter().any(|existing| existing.name == property.name) {
        return;
    }
    properties.push(property);
}

fn endpoint_type(nodes: &[NodeData], id: &str) -> String {
    nodes
        .iter()
        .find(|node| node.id == id)
        .and_then(|node| node.labels.iter().find(|label| !label.is_empty()))
        .cloned()
        .unwrap_or_else(|| "node".to_string())
}

fn json_type_name(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "bool",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

fn push_capability(capabilities: &mut Vec<Capability>, capability: Capability) {
    if !capabilities.contains(&capability) {
        capabilities.push(capability);
    }
}

fn push_relation(relations: &mut Vec<OntologyRelation>, relation: OntologyRelation) {
    if relations.iter().any(|existing| {
        existing.name == relation.name
            && existing.from_type == relation.from_type
            && existing.to_type == relation.to_type
            && existing.source == relation.source
    }) {
        return;
    }
    relations.push(relation);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::auto::schema::{
        ColumnInfo, ForeignKeyInfo, IndexInfo, IndexType, ReferentialAction, Relationship,
        RelationshipType, SpecialColumnType,
    };
    use crate::graph::{EdgeData, GraphDb, NodeData};
    use crate::nucleus::NucleusSystem;
    use serde_json::json;
    use std::collections::HashMap;

    fn assert_unit(vector: &[f32]) {
        assert_eq!(vector.len(), HASH_DIMENSIONS);
        let norm = vector.iter().map(|value| value * value).sum::<f32>().sqrt();
        assert!(
            (norm - 1.0).abs() < 1e-3,
            "expected unit length, norm={norm}"
        );
    }

    #[test]
    fn hash384_is_deterministic_384d_and_unit_length() {
        assert_eq!(HASH_MODEL_ID, "hash-384");
        assert_eq!(HASH_DIMENSIONS, 384);

        let first = embed_hash384("hello knowledge");
        let second = embed_hash384("hello knowledge");
        assert_eq!(first, second);
        assert_ne!(first, embed_hash384("other knowledge"));
        assert_unit(&first);
        assert_unit(&embed_hash384(""));
        assert_unit(&embed_hash384("café au lait"));

        let query = embed_hash384("apple pie cinnamon");
        let near = embed_hash384("apple pie cinnamon warm crust");
        let far = embed_hash384("orbital mechanics spacecraft trajectory");
        let near_score = cosine_similarity(&query, &near);
        let far_score = cosine_similarity(&query, &far);
        assert!(
            near_score > far_score,
            "expected overlapping tokens to score higher: near={near_score} far={far_score}"
        );
    }

    #[test]
    fn embedding_text_walks_objects_in_key_order() {
        let left = embedding_text(
            "users",
            &json!({"z": "last", "a": {"b": "inner", "a": 1}, "m": ["x", "y"]}),
        );
        let right = embedding_text(
            "users",
            &json!({"m": ["x", "y"], "a": {"a": 1, "b": "inner"}, "z": "last"}),
        );
        assert_eq!(left, right);
        assert_eq!(left, "users\ninner\nx\ny\nlast");
        assert_eq!(embed_hash384(&left), embed_hash384(&right));
    }

    #[test]
    fn rebuild_is_idempotent_and_projects_every_source() {
        let snapshot = sample_snapshot();
        let mut graph = KnowledgeGraph::new();
        graph.rebuild(&snapshot);

        assert_eq!(graph.entity_count(), 10);
        assert_eq!(
            graph
                .entities()
                .filter(|entity| entity.id == "sql:users:1")
                .count(),
            1
        );

        let user = graph.entity("sql:users:1").unwrap();
        assert_eq!(user.source, EntitySource::Sql);
        assert_eq!(user.payload["name"], json!("Alice Johnson"));
        assert_eq!(user.embedding.as_ref().unwrap().model_id, HASH_MODEL_ID);
        assert_eq!(user.embedding.as_ref().unwrap().vector.len(), 384);

        let order = graph.entity("sql:orders:10").unwrap();
        assert!(order.edges.iter().any(|edge| {
            edge.to == "sql:users:1"
                && edge.relation == "user_id"
                && edge.source == EntitySource::Sql
        }));

        let pie = graph.entity("tantivy:docs:pie").unwrap();
        assert_eq!(pie.source, EntitySource::Tantivy);
        assert_eq!(
            pie.payload["body"],
            json!("warm apple pie with cinnamon crust")
        );

        let alpha = graph.entity("nucleus:alpha").unwrap();
        assert_eq!(alpha.source, EntitySource::Nucleus);
        assert_eq!(alpha.spin, Some(2.5));
        assert_eq!(
            alpha.last_cause,
            Some(Cause {
                source: crate::nucleus::CauseSource::Sql,
                source_id: Some("orders:10".to_string()),
                reason: "order row updated".to_string(),
                at: 111,
            })
        );
        let alpha_json = serde_json::to_value(alpha).unwrap();
        assert_eq!(alpha_json["last_cause"]["source"], json!("sql"));
        assert_eq!(alpha_json["last_cause"]["source_id"], json!("orders:10"));
        assert_eq!(alpha_json["last_cause"]["reason"], json!("order row updated"));
        assert_eq!(alpha_json["last_cause"]["at"], json!(111));
        assert_eq!(alpha.payload["spin"], json!(2.5));
        assert_eq!(alpha.payload["last_cause"]["source"], json!("sql"));
        assert_eq!(alpha.payload["last_cause"]["source_id"], json!("orders:10"));
        assert!(alpha.edges.iter().any(|edge| {
            edge.to == "nucleus:beta"
                && edge.relation == "electron"
                && edge.source == EntitySource::Nucleus
        }));

        let alice = graph.entity("petgraph:alice").unwrap();
        assert_eq!(alice.source, EntitySource::Petgraph);
        assert!(alice.edges.iter().any(|edge| {
            edge.to == "petgraph:bob"
                && edge.relation == "KNOWS"
                && edge.source == EntitySource::Petgraph
        }));

        let embedded = graph.entity("embedding:note-1").unwrap();
        assert_eq!(embedded.source, EntitySource::Embedding);
        assert_eq!(embedded.embedding.as_ref().unwrap().model_id, "hash-384");

        let mut sources: Vec<_> = graph.entities().map(|entity| entity.source).collect();
        sources.sort();
        sources.dedup();
        assert_eq!(
            sources,
            vec![
                EntitySource::Sql,
                EntitySource::Tantivy,
                EntitySource::Nucleus,
                EntitySource::Petgraph,
                EntitySource::Embedding,
            ]
        );

        let users = graph
            .ontology()
            .entity_types
            .iter()
            .find(|entity_type| entity_type.name == "users")
            .unwrap();
        assert!(users.capabilities.contains(&Capability::Vector));
        assert!(users.capabilities.contains(&Capability::FullText));
        assert!(users.capabilities.contains(&Capability::Geo));
        assert!(users.capabilities.contains(&Capability::Time));
        let bio = users
            .properties
            .iter()
            .find(|property| property.name == "bio")
            .unwrap();
        assert_eq!(bio.sensitivity.as_deref(), Some("pii"));
        assert!(bio.capabilities.contains(&Capability::FullText));
        let name = users
            .properties
            .iter()
            .find(|property| property.name == "name")
            .unwrap();
        assert!(name.capabilities.contains(&Capability::FullText));
        assert!(graph.ontology().relations.iter().any(|relation| {
            relation.name == "user_id"
                && relation.from_type == "orders"
                && relation.to_type == "users"
                && relation.source == EntitySource::Sql
        }));
        assert!(graph.ontology().relations.iter().any(|relation| {
            relation.name == "electron" && relation.source == EntitySource::Nucleus
        }));
        assert!(graph.ontology().relations.iter().any(|relation| {
            relation.name == "KNOWS"
                && relation.from_type == "Person"
                && relation.to_type == "Person"
                && relation.source == EntitySource::Petgraph
        }));
        assert!(graph
            .ontology()
            .entity_types
            .iter()
            .any(|entity_type| entity_type.source == EntitySource::Tantivy));
        assert!(graph
            .ontology()
            .entity_types
            .iter()
            .any(|entity_type| entity_type.source == EntitySource::Embedding));

        let ids: Vec<_> = graph.entities().map(|entity| entity.id.clone()).collect();
        let edges_before = edge_keys(&graph);
        let pie_vector = pie.embedding.clone();
        assert_eq!(graph.edge_count(), edges_before.len());

        graph.rebuild(&snapshot);
        let ids_again: Vec<_> = graph.entities().map(|entity| entity.id.clone()).collect();
        assert_eq!(ids, ids_again);
        assert_eq!(edges_before, edge_keys(&graph));
        assert_eq!(graph.entity_count(), 10);
        assert_eq!(
            graph.entity("tantivy:docs:pie").unwrap().embedding,
            pie_vector
        );

        graph.rebuild(&KnowledgeSnapshot::default());
        assert_eq!(graph.entity_count(), 0);
        assert_eq!(graph.edge_count(), 0);
        assert!(graph.entity("sql:users:1").is_none());
        assert!(graph.entity("nucleus:alpha").is_none());
        assert!(graph.ontology().entity_types.is_empty());
    }

    #[test]
    fn similarity_returns_the_closer_text_first() {
        let graph = KnowledgeGraph::project(&sample_snapshot());
        assert!(graph.search("apple pie", 0).is_empty());

        let pie = graph.entity("tantivy:docs:pie").unwrap();
        let exact = embedding_text(&pie.label, &pie.payload);
        let exact_hits = graph.search(&exact, 5);
        assert_eq!(exact_hits[0].entity_id, "tantivy:docs:pie");
        assert_eq!(exact_hits[0].source, EntitySource::Tantivy);
        assert!(exact_hits[0].score > 0.99);

        let hits = graph.search("apple pie cinnamon", 20);
        let pie_at = hits
            .iter()
            .position(|hit| hit.entity_id == "tantivy:docs:pie")
            .unwrap();
        let orbit_at = hits
            .iter()
            .position(|hit| hit.entity_id == "tantivy:docs:orbit")
            .unwrap();
        assert!(pie_at < orbit_at);
        assert!(hits[pie_at].score > hits[orbit_at].score);

        let cedar = graph.search("cedar wood shavings", 3);
        assert_eq!(cedar[0].entity_id, "embedding:note-1");
        assert_eq!(cedar[0].source, EntitySource::Embedding);

        let supplied = KnowledgeGraph::project(&KnowledgeSnapshot {
            embeddings: vec![EmbeddingSnapshot {
                id: "external-1".to_string(),
                text: "externally supplied vector".to_string(),
                vector: Some(vec![2.0, 0.0, 0.0]),
                model_id: None,
            }],
            ..KnowledgeSnapshot::default()
        });
        let external = supplied.entity("embedding:external-1").unwrap();
        assert_eq!(
            external.embedding.as_ref().map(|embedding| embedding.model_id.as_str()),
            Some(PROVIDED_MODEL_ID)
        );
        assert!(supplied.search("externally supplied vector", 5).is_empty());
    }

    #[test]
    fn high_spin_filters_nucleus_entities() {
        let graph = KnowledgeGraph::project(&sample_snapshot());
        let hot = graph.high_spin(1.0);
        assert_eq!(hot.len(), 2);
        assert_eq!(hot[0].id, "nucleus:alpha");
        assert_eq!(hot[1].id, "nucleus:gamma");
        assert_eq!(
            hot[0].last_cause.as_ref().and_then(|cause| cause.source_id.as_deref()),
            Some("orders:10")
        );
        assert!(hot
            .iter()
            .all(|entity| entity.source == EntitySource::Nucleus));
        assert!(hot.iter().all(|entity| entity.spin.unwrap() >= 1.0));
        assert!(graph.high_spin(3.0).is_empty());

        let warm = graph.high_spin(0.25);
        assert!(warm.iter().any(|entity| entity.id == "nucleus:beta"));
        assert!(warm
            .iter()
            .all(|entity| entity.source == EntitySource::Nucleus));
        assert!(!warm.iter().any(|entity| entity.id.starts_with("sql:")));
        assert!(!warm.iter().any(|entity| entity.id.starts_with("petgraph:")));
    }

    #[tokio::test]
    async fn rebuild_from_reads_nucleus_and_petgraph() {
        let nucleus = NucleusSystem::new();
        nucleus
            .create_atom("alpha", json!({"note": "temperature rising"}))
            .await;
        nucleus.update_spin("alpha", 0.8).await;
        nucleus.add_electron("alpha", "beta").await;

        let graph_db = GraphDb::new();
        graph_db
            .create_node("alice", vec!["Person".to_string()], HashMap::new())
            .await;
        graph_db
            .create_node("bob", vec!["Person".to_string()], HashMap::new())
            .await;
        graph_db
            .create_edge("alice", "bob", "KNOWS", HashMap::new())
            .await
            .unwrap();

        let mut graph = KnowledgeGraph::new();
        graph
            .rebuild_from(
                KnowledgeSnapshot::default(),
                Some(&nucleus),
                Some(&graph_db),
            )
            .await;

        let alpha = graph.entity("nucleus:alpha").unwrap();
        assert_eq!(alpha.source, EntitySource::Nucleus);
        assert_eq!(alpha.spin, Some(0.8));
        assert_eq!(alpha.payload["note"], json!("temperature rising"));
        assert_eq!(
            alpha.last_cause.as_ref().map(|cause| cause.source.clone()),
            Some(crate::nucleus::CauseSource::Nucleus)
        );
        assert_eq!(
            alpha.last_cause.as_ref().map(|cause| cause.reason.as_str()),
            Some("electron added")
        );
        assert_eq!(alpha.payload["spin"], json!(0.8));
        assert_eq!(alpha.payload["last_cause"]["source"], json!("nucleus"));
        assert_eq!(
            alpha.payload["last_cause"]["reason"],
            json!("electron added")
        );
        assert!(alpha
            .edges
            .iter()
            .any(|edge| { edge.relation == "electron" && edge.to == "nucleus:beta" }));
        assert_eq!(nucleus.count().await, 1);

        let alice = graph.entity("petgraph:alice").unwrap();
        assert!(alice.edges.iter().any(|edge| {
            edge.relation == "KNOWS"
                && edge.to == "petgraph:bob"
                && edge.source == EntitySource::Petgraph
        }));
        assert_eq!(graph_db.node_count().await, 2);
        assert_eq!(graph_db.edge_count().await, 1);

        graph
            .rebuild_from(
                KnowledgeSnapshot::default(),
                Some(&nucleus),
                Some(&graph_db),
            )
            .await;
        assert_eq!(graph.entity_count(), 3);
        assert_eq!(graph.edge_count(), 2);
    }

    fn edge_keys(graph: &KnowledgeGraph) -> Vec<(String, String, String, EntitySource)> {
        let mut keys: Vec<_> = graph
            .edges()
            .into_iter()
            .map(|(from, edge)| (from, edge.relation, edge.to, edge.source))
            .collect();
        keys.sort();
        keys
    }

    fn sample_snapshot() -> KnowledgeSnapshot {
        let user = SqlRowSnapshot {
            table: "users".to_string(),
            id: "1".to_string(),
            row: json!({"id": 1, "name": "Alice Johnson", "bio": "mathematician and writer"}),
        };
        KnowledgeSnapshot {
            schemas: vec![users_schema(), orders_schema()],
            sensitivity: vec![ColumnSensitivity {
                table: "users".to_string(),
                column: "bio".to_string(),
                label: "pii".to_string(),
            }],
            sql_rows: vec![
                user.clone(),
                user,
                SqlRowSnapshot {
                    table: "orders".to_string(),
                    id: "10".to_string(),
                    row: json!({"id": 10, "user_id": 1, "note": "laptop order"}),
                },
            ],
            tantivy_docs: vec![
                TantivyDocSnapshot {
                    index: "docs".to_string(),
                    doc_id: "pie".to_string(),
                    fields: json!({"body": "warm apple pie with cinnamon crust"}),
                },
                TantivyDocSnapshot {
                    index: "docs".to_string(),
                    doc_id: "orbit".to_string(),
                    fields: json!({"body": "orbital mechanics of a spacecraft trajectory"}),
                },
            ],
            atoms: vec![
                atom(
                    "alpha",
                    json!({"note": "temperature rising fast"}),
                    vec!["beta"],
                    2.5,
                ),
                atom("beta", json!({"note": "idle gauge"}), vec![], 0.25),
                atom("gamma", json!({"note": "gamma checkpoint"}), vec![], 1.0),
            ],
            graph_nodes: vec![person_node("alice", "Alice"), person_node("bob", "Bob")],
            graph_edges: vec![PetgraphEdgeSnapshot {
                from_id: "alice".to_string(),
                to_id: "bob".to_string(),
                data: EdgeData {
                    relationship_type: "KNOWS".to_string(),
                    properties: HashMap::new(),
                },
            }],
            embeddings: vec![EmbeddingSnapshot {
                id: "note-1".to_string(),
                text: "cedar wood shavings".to_string(),
                vector: None,
                model_id: None,
            }],
            lineage_nodes: Vec::new(),
            lineage_edges: Vec::new(),
        }
    }

    fn users_schema() -> TableSchema {
        TableSchema {
            table_name: "users".to_string(),
            columns: vec![
                column("id", "integer", None),
                column("name", "text", None),
                column("bio", "text", Some(SpecialColumnType::FullText)),
                column(
                    "embedding",
                    "vector",
                    Some(SpecialColumnType::Vector { dimensions: 384 }),
                ),
                column("location", "geography", Some(SpecialColumnType::Geography)),
                column("created_at", "timestamp", None),
            ],
            indexes: vec![IndexInfo {
                name: "users_name_fts".to_string(),
                index_type: IndexType::FullText,
                columns: vec!["name".to_string()],
                unique: false,
            }],
            primary_key: vec!["id".to_string()],
            foreign_keys: vec![],
            relationships: vec![],
        }
    }

    fn orders_schema() -> TableSchema {
        TableSchema {
            table_name: "orders".to_string(),
            columns: vec![
                column("id", "integer", None),
                column("user_id", "integer", None),
                column("note", "text", None),
            ],
            indexes: vec![],
            primary_key: vec!["id".to_string()],
            foreign_keys: vec![ForeignKeyInfo {
                column: "user_id".to_string(),
                referenced_table: "users".to_string(),
                referenced_column: "id".to_string(),
                on_delete: ReferentialAction::NoAction,
                on_update: ReferentialAction::NoAction,
            }],
            relationships: vec![Relationship {
                name: "customer".to_string(),
                relationship_type: RelationshipType::BelongsTo,
                related_table: "users".to_string(),
                local_column: "user_id".to_string(),
                foreign_column: "id".to_string(),
            }],
        }
    }

    fn column(name: &str, data_type: &str, special: Option<SpecialColumnType>) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: data_type.to_string(),
            nullable: name != "id",
            default_value: None,
            is_primary_key: name == "id",
            is_foreign_key: name == "user_id",
            auto_increment: name == "id",
            max_length: None,
            numeric_precision: None,
            numeric_scale: None,
            special_type: special,
        }
    }

    fn atom(id: &str, nucleus: serde_json::Value, electrons: Vec<&str>, spin: f64) -> Atom {
        Atom {
            id: id.to_string(),
            nucleus,
            electrons: electrons.into_iter().map(str::to_string).collect(),
            spin,
            version: 1,
            last_updated: 0,
            metadata: HashMap::new(),
            last_cause: Some(Cause {
                source: crate::nucleus::CauseSource::Sql,
                source_id: Some("orders:10".to_string()),
                reason: "order row updated".to_string(),
                at: 111,
            }),
        }
    }

    fn person_node(id: &str, name: &str) -> NodeData {
        let mut properties = HashMap::new();
        properties.insert("name".to_string(), json!(name));
        NodeData {
            id: id.to_string(),
            labels: vec!["Person".to_string()],
            properties,
        }
    }

    #[tokio::test]
    async fn cross_store_caused_by_and_lance_links() {
        let snapshot = KnowledgeSnapshot {
            schemas: vec![users_schema(), orders_schema()],
            sql_rows: vec![
                SqlRowSnapshot {
                    table: "users".to_string(),
                    id: "1".to_string(),
                    row: json!({"id": 1, "name": "Alice"}),
                },
                SqlRowSnapshot {
                    table: "orders".to_string(),
                    id: "10".to_string(),
                    row: json!({"id": 10, "user_id": 1, "note": "priority shipment"}),
                },
            ],
            atoms: vec![Atom {
                id: "alert-1".to_string(),
                nucleus: json!({"entity_id": "sql:users:1", "status": "hot"}),
                electrons: vec![],
                spin: 0.95,
                version: 1,
                last_updated: 100,
                metadata: HashMap::new(),
                last_cause: Some(
                    Cause::new(crate::nucleus::CauseSource::Sql, "order updated")
                        .with_source_id("orders:10"),
                ),
            }],
            embeddings: vec![EmbeddingSnapshot {
                id: "lance:orders:10".to_string(),
                text: "orders priority shipment".to_string(),
                vector: Some(vec![1.0, 0.0, 0.0]),
                model_id: Some("lance".to_string()),
            }],
            ..KnowledgeSnapshot::default()
        };

        let graph = KnowledgeGraph::project(&snapshot);

        let alert = graph.entity("nucleus:alert-1").unwrap();
        assert!(alert.edges.iter().any(|edge| {
            edge.to == "sql:orders:10"
                && edge.relation == "caused_by"
                && edge.source == EntitySource::Nucleus
                && edge.properties["cause_source"] == json!("sql")
        }));
        assert!(alert.edges.iter().any(|edge| {
            edge.to == "sql:users:1"
                && edge.relation == "references"
                && edge.source == EntitySource::Nucleus
        }));

        let lance_vec = graph.entity("embedding:lance:orders:10").unwrap();
        assert!(lance_vec.edges.iter().any(|edge| {
            edge.to == "sql:orders:10"
                && edge.relation == "vector_of"
                && edge.source == EntitySource::Embedding
        }));

        let order = graph.entity("sql:orders:10").unwrap();
        assert!(order.edges.iter().any(|edge| {
            edge.to == "embedding:lance:orders:10"
                && edge.relation == "has_embedding"
                && edge.source == EntitySource::Sql
        }));

        let shared = SharedKnowledgeGraph::new(graph);
        let stats = shared.stats().await;
        assert_eq!(stats.entity_count, 4);
        assert!(stats.edge_count >= 5);
        assert_eq!(
            stats.ontology_entity_types,
            shared.ontology().await.entity_types.len()
        );
        assert_eq!(
            stats.ontology_relations,
            shared.ontology().await.relations.len()
        );
    }

    #[tokio::test]
    async fn debounced_refresh_coalesces_bursts() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (tx, rx) = tokio::sync::mpsc::channel::<()>(64);
        let runs = Arc::new(AtomicUsize::new(0));
        let runs_clone = runs.clone();

        let task = tokio::spawn(run_debounced_refresh(
            rx,
            std::time::Duration::from_millis(40),
            move || {
                let runs = runs_clone.clone();
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                }
            },
        ));

        for _ in 0..20 {
            tx.send(()).await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        drop(tx);
        task.await.unwrap();

        let total = runs.load(Ordering::SeqCst);
        assert!(
            (1..=2).contains(&total),
            "expected burst of 20 triggers to coalesce into 1-2 refreshes, got {total}"
        );
    }

    #[tokio::test]
    async fn lineage_projection_and_sql_links() {
        let lineage = LineageManager::new();
        lineage
            .add_node(LineageNode {
                id: "orders".to_string(),
                name: "orders".to_string(),
                node_type: LineageNodeType::Table,
                metadata: HashMap::from([("schema".to_string(), "public".to_string())]),
            })
            .await;
        lineage
            .add_node(LineageNode {
                id: "revenue_mv".to_string(),
                name: "revenue_mv".to_string(),
                node_type: LineageNodeType::View,
                metadata: HashMap::new(),
            })
            .await;
        lineage
            .track_query(
                "q1",
                "SELECT sum(total) FROM orders",
                vec!["orders".to_string()],
                Some("revenue_mv".to_string()),
            )
            .await;

        let mut snapshot = KnowledgeSnapshot {
            sql_rows: vec![SqlRowSnapshot {
                table: "orders".to_string(),
                id: "1".to_string(),
                row: json!({"id": 1, "total": 42}),
            }],
            ..KnowledgeSnapshot::default()
        };
        snapshot.include_lineage(&lineage).await;

        let graph = KnowledgeGraph::project(&snapshot);

        for node_id in ["lineage:orders", "lineage:revenue_mv", "lineage:q1"] {
            let entity = graph
                .entity(node_id)
                .unwrap_or_else(|| panic!("missing lineage entity {node_id}"));
            assert_eq!(entity.source, EntitySource::Sql);
            assert_eq!(entity.payload["kind"], json!("lineage"));
            let embedding = entity.embedding.as_ref().expect("missing embedding");
            assert_eq!(embedding.model_id, HASH_MODEL_ID);
            assert_eq!(embedding.vector.len(), HASH_DIMENSIONS);
        }

        let orders_node = graph.entity("lineage:orders").unwrap();
        assert_eq!(orders_node.payload["node_type"], json!("table"));
        assert!(orders_node.edges.iter().any(|edge| {
            edge.to == "lineage:q1"
                && edge.relation == "depends_on"
                && edge.source == EntitySource::Sql
                && edge.properties["kind"] == json!("lineage")
                && edge.properties["transformation"] == json!("SELECT sum(total) FROM orders")
        }));

        let query_node = graph.entity("lineage:q1").unwrap();
        assert_eq!(query_node.payload["node_type"], json!("query"));
        assert!(query_node.edges.iter().any(|edge| {
            edge.to == "lineage:revenue_mv"
                && edge.relation == "derived_from"
                && edge.source == EntitySource::Sql
                && edge.properties["kind"] == json!("lineage")
        }));

        let order_row = graph.entity("sql:orders:1").unwrap();
        assert!(order_row.edges.iter().any(|edge| {
            edge.to == "lineage:orders"
                && edge.relation == "in_table_lineage"
                && edge.source == EntitySource::Sql
        }));

        let ontology = graph.ontology();
        assert!(ontology
            .entity_types
            .iter()
            .any(|entity_type| entity_type.name == "lineage_node"
                && entity_type.source == EntitySource::Sql));
        assert!(ontology.relations.iter().any(|relation| {
            relation.name == "depends_on"
                && relation.from_type == "lineage_node"
                && relation.to_type == "lineage_node"
                && relation.source == EntitySource::Sql
        }));
        assert!(ontology.relations.iter().any(|relation| {
            relation.name == "derived_from"
                && relation.from_type == "lineage_node"
                && relation.to_type == "lineage_node"
                && relation.source == EntitySource::Sql
        }));
    }
}
