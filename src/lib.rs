use clap::{Parser, Subcommand};
use std::path::PathBuf;
use tokio::net::TcpListener;
use tracing::{info, warn, Level};
use tracing_subscriber::FmtSubscriber;

pub mod api;
pub mod cluster;
pub mod embedded;
pub mod engine;
pub mod security;
pub mod udf;
// pub mod udf; // Removed duplicate
pub mod common;
pub mod rlm; // Shared types

// MiracleAuth - Post-Quantum Security Suite
pub mod auth;
pub mod mpc;
pub mod ratchet;
pub mod signing;

// Advanced feature modules
pub mod audit;
pub mod blob;
pub mod chat;
pub mod fulltext;
pub mod geospatial;
pub mod graph;
pub mod logs;
pub mod optimizer;
pub mod realtime;
pub mod store;
pub mod timeseries;
pub mod vector;
// pub mod chat; // Duplicate
pub mod extensions;
pub mod knowledge;
pub mod nucleus;

// Enterprise modules
pub mod analytics;
pub mod backup;
pub mod cache;
pub mod federation;
pub mod financial;
pub mod governance;
pub mod healthcare;
pub mod integration;
pub mod iot;
pub mod observability;
pub mod protocol;
pub mod quality;

// Time Travel & Data Versioning
pub mod version;

// Specialized modules
pub mod aggregate;
pub mod ai;
pub mod alert;
pub mod analyze;
pub mod blockchain;
pub mod bootstrap;
pub mod buffer;
pub mod builder;
pub mod cast;
pub mod catalog;
pub mod catcache;
pub mod changelog;
pub mod checkpoint;
pub mod cli;
pub mod clog;
pub mod collation;
pub mod comment;
pub mod compression;
pub mod config;
pub mod constraint;
pub mod crypto;
pub mod cursor;
pub mod dependency;
pub mod diff;
pub mod docs;
pub mod domain;
pub mod events;
pub mod executor;
pub mod explain;
pub mod export;
pub mod expr;
pub mod fdw;
pub mod format;
pub mod fsm;
pub mod health;
pub mod heap;
pub mod hook;
pub mod import;
pub mod index;
pub mod label;
pub mod lineage;
pub mod locking;
pub mod matview;
pub mod metrics;
pub mod migration;
pub mod ml;
pub mod monitor;
pub mod multixact;
pub mod namespace;
pub mod nlp;
pub mod notification;
pub mod operator;
pub mod parser;
pub mod partition;
pub mod permission;
pub mod pipeline;
pub mod plan;
pub mod planner;
pub mod plugin;
pub mod policy;
pub mod pool;
pub mod portal;
pub mod postmaster;
pub mod prepared;
pub mod privilege;
pub mod profiler;
pub mod publication;
pub mod quota;
pub mod ratelimit;
pub mod recovery;
pub mod relcache;
pub mod replication;
pub mod retry;
pub mod rewrite;
pub mod routine;
pub mod rule;
pub mod sampling;
pub mod scheduler;
pub mod schema;
pub mod search;
pub mod sequence;
pub mod session;
pub mod slot;
pub mod smgr;
pub mod snapshot;
pub mod stats;
pub mod storage;
pub mod streaming;
pub mod subscription;
pub mod syscache;
pub mod tablespace;
pub mod tcop;
pub mod template;
pub mod testing;
pub mod toast;
pub mod trace;
pub mod transform;
pub mod vacuum;
pub mod validation;
pub mod variable;
pub mod view;
pub mod vm;
pub mod wal;
pub mod workflow;
pub mod xact;

// Removed global_allocator (moved to bin)

// Core modules
// ... (modules remain)

// ...

#[derive(Parser)]
#[command(name = "miracledb")]
#[command(about = "MiracleDb - The Ultimate Database", long_about = None)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Commands>,
}

#[derive(Subcommand)]
pub enum Commands {
    /// Start the database server (default)
    Start {
        /// HTTP API port to listen on
        #[arg(short, long, default_value = "8080")]
        port: u16,
        /// PostgreSQL wire protocol port (0 disables PG wire server; defaults to MIRACLEDB_PG_PORT or 5432)
        #[arg(long)]
        pg_port: Option<u16>,
    },
    /// Start the interactive CLI client
    Cli {
        /// Host to connect to
        #[arg(long, default_value = "localhost:8080")]
        host: String,
    },
    /// Initialize a new configuration file
    Init {
        /// Output path for config file
        #[arg(short, long, default_value = "miracledb.toml")]
        output: String,
    },
    /// Check server status
    Status {
        /// Host to connect to
        #[arg(short, long, default_value = "localhost:8080")]
        host: String,
    },
    /// Administrative commands
    Admin {
        #[command(subcommand)]
        command: AdminCommands,
    },
    /// Authentication commands
    Auth {
        #[command(subcommand)]
        command: AuthCommands,
    },
    /// Generate a JWT token for API authentication
    Token {
        /// Username/subject for the token
        #[arg(short, long, default_value = "admin")]
        user: String,
        /// Comma-separated roles (e.g., "admin,user")
        #[arg(short, long, default_value = "admin")]
        roles: String,
        /// Token expiry in days
        #[arg(short, long, default_value = "365")]
        expiry_days: u64,
    },
    /// ML model management commands
    #[cfg(feature = "nlp")]
    Ml {
        #[command(subcommand)]
        command: MlCommands,
    },
}

#[derive(Subcommand)]
pub enum AdminCommands {
    /// Create a new user
    CreateUser {
        /// Username
        username: String,
    },
}

#[derive(Subcommand)]
pub enum AuthCommands {
    /// Login to the server
    Login {
        /// Username
        #[arg(short, long)]
        username: String,
        /// Password
        #[arg(short, long)]
        password: String,
    },
}

#[cfg(feature = "nlp")]
#[derive(Subcommand)]
pub enum MlCommands {
    /// Download a model from HuggingFace
    Download {
        /// HuggingFace model ID (e.g., "sentence-transformers/all-MiniLM-L6-v2")
        #[arg(long)]
        model_id: String,
        /// Local name for the model
        #[arg(long)]
        name: String,
        /// Cache directory (default: ./data/models)
        #[arg(long, default_value = "./data/models")]
        cache_dir: String,
    },
    /// List all loaded models
    List,
    /// Get information about a model
    Info {
        /// Model name
        name: String,
    },
    /// Unload a model
    Unload {
        /// Model name
        name: String,
    },
    /// Test embedding generation
    Test {
        /// Model name
        #[arg(long)]
        model: String,
        /// Text to embed
        #[arg(long)]
        text: String,
    },
}

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    // Initialize Logging/Tracing
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");

    match cli.command {
        Some(Commands::Cli { host }) => {
            cli::run_cli(host).await?;
        }
        Some(Commands::Start { port, pg_port }) => {
            let env_pg_port = std::env::var("MIRACLEDB_PG_PORT").ok();
            let resolved_pg_port = resolve_pg_port(pg_port, env_pg_port.as_deref());
            start_server(port, resolved_pg_port).await?;
        }
        Some(Commands::Init { output }) => {
            cli::run_init(output).await?;
        }
        Some(Commands::Status { host }) => {
            cli::run_status(host).await?;
        }
        Some(Commands::Admin { command }) => {
            cli::run_admin(command).await?;
        }
        Some(Commands::Auth { command }) => {
            cli::run_auth(command).await?;
        }
        Some(Commands::Token {
            user,
            roles,
            expiry_days,
        }) => {
            cli::generate_token(&user, &roles, expiry_days);
        }
        #[cfg(feature = "nlp")]
        Some(Commands::Ml { command }) => {
            cli::run_ml(command).await?;
        }
        None => {
            // Default to starting server on 8080 if no command provided
            let env_pg_port = std::env::var("MIRACLEDB_PG_PORT").ok();
            let resolved_pg_port = resolve_pg_port(None, env_pg_port.as_deref());
            start_server(8080, resolved_pg_port).await?;
        }
    }

    Ok(())
}

fn resolve_pg_port(cli_port: Option<u16>, env_val: Option<&str>) -> u16 {
    cli_port
        .or_else(|| env_val.and_then(|v| v.trim().parse::<u16>().ok()))
        .unwrap_or(5432)
}

/// Initialize test tables for demonstration if no tables exist
async fn initialize_test_tables(
    engine: &engine::MiracleEngine,
) -> Result<(), Box<dyn std::error::Error>> {
    // Check if tables already exist
    let existing_tables = engine.list_tables().await;
    if !existing_tables.is_empty() {
        info!("Tables already exist, skipping test data initialization");
        return Ok(());
    }

    info!("No tables found, creating test tables for demonstration...");

    // Create users table
    engine
        .query(
            "CREATE TABLE users (id INTEGER, name VARCHAR(100), email VARCHAR(100), age INTEGER)",
        )
        .await?
        .collect()
        .await?;
    info!("Created 'users' table");

    // Create products table
    engine
        .query("CREATE TABLE products (id INTEGER, name VARCHAR(200), description VARCHAR(500), price DOUBLE, stock INTEGER, category VARCHAR(50))")
        .await?
        .collect()
        .await?;
    info!("Created 'products' table");

    // Create orders table
    engine
        .query("CREATE TABLE orders (id INTEGER, user_id INTEGER, product_id INTEGER, quantity INTEGER, total_price DOUBLE, status VARCHAR(20))")
        .await?
        .collect()
        .await?;
    info!("Created 'orders' table");

    // Insert sample data - users
    engine
        .query("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice Johnson', 'alice@example.com', 28)")
        .await?
        .collect()
        .await?;
    engine
        .query("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob Smith', 'bob@example.com', 34)")
        .await?
        .collect()
        .await?;
    engine
        .query("INSERT INTO users (id, name, email, age) VALUES (3, 'Carol Williams', 'carol@example.com', 42)")
        .await?
        .collect()
        .await?;

    // Insert sample data - products
    engine
        .query("INSERT INTO products (id, name, description, price, stock, category) VALUES (1, 'Laptop Pro', 'High-performance laptop', 1299.99, 50, 'Electronics')")
        .await?
        .collect()
        .await?;
    engine
        .query("INSERT INTO products (id, name, description, price, stock, category) VALUES (2, 'Wireless Mouse', 'Ergonomic wireless mouse', 29.99, 200, 'Accessories')")
        .await?
        .collect()
        .await?;
    engine
        .query("INSERT INTO products (id, name, description, price, stock, category) VALUES (3, 'USB-C Cable', '6ft USB-C charging cable', 15.99, 500, 'Accessories')")
        .await?
        .collect()
        .await?;

    // Insert sample data - orders
    engine
        .query("INSERT INTO orders (id, user_id, product_id, quantity, total_price, status) VALUES (1, 1, 1, 1, 1299.99, 'completed')")
        .await?
        .collect()
        .await?;
    engine
        .query("INSERT INTO orders (id, user_id, product_id, quantity, total_price, status) VALUES (2, 2, 2, 2, 59.98, 'shipped')")
        .await?
        .collect()
        .await?;
    engine
        .query("INSERT INTO orders (id, user_id, product_id, quantity, total_price, status) VALUES (3, 1, 3, 3, 47.97, 'pending')")
        .await?
        .collect()
        .await?;

    info!("Test tables and data created successfully (3 tables, 9 total rows)");

    Ok(())
}

const STARTUP_SQL_SAMPLE_LIMIT: usize = 32;
const STARTUP_TANTIVY_DOC_LIMIT: usize = 32;
const STARTUP_LANCE_EMBEDDING_LIMIT: usize = 32;

async fn build_startup_knowledge_snapshot(
    engine: &engine::MiracleEngine,
    fulltext_manager: &fulltext::FullTextIndexManager,
) -> knowledge::KnowledgeSnapshot {
    let mut snapshot = knowledge::KnowledgeSnapshot::default();

    for table_name in engine.list_tables().await {
        let schema_result =
            api::auto::schema::discover_table_schema(&table_name, engine)
                .await
                .map_err(|error| error.to_string());
        match schema_result {
            Ok(schema) => {
                snapshot
                    .sql_rows
                    .extend(sample_sql_rows(engine, &schema).await);
                snapshot.schemas.push(schema);
            }
            Err(error) => warn!(
                "Skipping schema discovery for table '{}' while rebuilding knowledge graph: {}",
                table_name, error
            ),
        }
    }

    match fulltext_manager.snapshot_documents(STARTUP_TANTIVY_DOC_LIMIT) {
        Ok(documents) => {
            snapshot.tantivy_docs.extend(documents.into_iter().map(|document| {
                knowledge::TantivyDocSnapshot {
                    index: document.index_name,
                    doc_id: document.doc_id,
                    fields: document.fields,
                }
            }));
        }
        Err(error) => warn!(
            "Skipping Tantivy bootstrap harvest while rebuilding knowledge graph: {}",
            error
        ),
    }

    snapshot
}

async fn sample_sql_rows(
    engine: &engine::MiracleEngine,
    schema: &api::auto::schema::TableSchema,
) -> Vec<knowledge::SqlRowSnapshot> {
    let query = format!(
        "SELECT * FROM {} LIMIT {}",
        schema.table_name, STARTUP_SQL_SAMPLE_LIMIT
    );
    let dataframe = match engine.query(&query).await {
        Ok(dataframe) => dataframe,
        Err(error) => {
            warn!(
                "Skipping SQL row sampling for table '{}' while rebuilding knowledge graph: {}",
                schema.table_name, error
            );
            return Vec::new();
        }
    };
    let batches = match dataframe.collect().await {
        Ok(batches) => batches,
        Err(error) => {
            warn!(
                "Skipping SQL row sampling for table '{}' after collect failure: {}",
                schema.table_name, error
            );
            return Vec::new();
        }
    };

    record_batches_to_json_rows(&batches)
        .into_iter()
        .enumerate()
        .map(|(ordinal, row)| {
            let id = row_identity(schema, &row, ordinal);
            knowledge::SqlRowSnapshot {
                table: schema.table_name.clone(),
                id,
                row: serde_json::Value::Object(row),
            }
        })
        .collect()
}

fn row_identity(
    schema: &api::auto::schema::TableSchema,
    row: &serde_json::Map<String, serde_json::Value>,
    ordinal: usize,
) -> String {
    if !schema.primary_key.is_empty() {
        let primary_key: Option<Vec<String>> = schema
            .primary_key
            .iter()
            .map(|column| {
                row.get(column)
                    .map(|value| format!("{column}={}", json_identity(value)))
            })
            .collect();
        if let Some(primary_key) = primary_key {
            return primary_key.join(",");
        }
    }

    if let Some(id) = row.get("id") {
        return json_identity(id);
    }

    format!("row-{ordinal}")
}

fn json_identity(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Number(number) => number.to_string(),
        serde_json::Value::Bool(flag) => flag.to_string(),
        serde_json::Value::Null => "null".to_string(),
        other => other.to_string(),
    }
}

fn record_batches_to_json_rows(
    batches: &[arrow::record_batch::RecordBatch],
) -> Vec<serde_json::Map<String, serde_json::Value>> {
    let mut rows = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        for row_idx in 0..batch.num_rows() {
            let mut row = serde_json::Map::new();
            for col_idx in 0..batch.num_columns() {
                let field_name = schema.field(col_idx).name().clone();
                let value = arrow_scalar_to_json(batch.column(col_idx).as_ref(), row_idx);
                row.insert(field_name, value);
            }
            rows.push(row);
        }
    }
    rows
}

fn arrow_scalar_to_json(col: &dyn arrow::array::Array, row: usize) -> serde_json::Value {
    use arrow::array::{
        BooleanArray, Date32Array, Date64Array, Float32Array, Float64Array, Int16Array, Int32Array,
        Int64Array, Int8Array, LargeStringArray, StringArray, UInt16Array, UInt32Array,
        UInt64Array, UInt8Array,
    };
    use arrow::datatypes::DataType;

    if col.is_null(row) {
        return serde_json::Value::Null;
    }

    match col.data_type() {
        DataType::Boolean => {
            let arr = col.as_any().downcast_ref::<BooleanArray>().unwrap();
            serde_json::Value::Bool(arr.value(row))
        }
        DataType::Int8 => {
            let arr = col.as_any().downcast_ref::<Int8Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Int16 => {
            let arr = col.as_any().downcast_ref::<Int16Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Int32 => {
            let arr = col.as_any().downcast_ref::<Int32Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Int64 => {
            let arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt8 => {
            let arr = col.as_any().downcast_ref::<UInt8Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt16 => {
            let arr = col.as_any().downcast_ref::<UInt16Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt32 => {
            let arr = col.as_any().downcast_ref::<UInt32Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt64 => {
            let arr = col.as_any().downcast_ref::<UInt64Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Float32 => {
            let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Float64 => {
            let arr = col.as_any().downcast_ref::<Float64Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Utf8 => {
            let arr = col.as_any().downcast_ref::<StringArray>().unwrap();
            serde_json::Value::String(arr.value(row).to_string())
        }
        DataType::LargeUtf8 => {
            let arr = col.as_any().downcast_ref::<LargeStringArray>().unwrap();
            serde_json::Value::String(arr.value(row).to_string())
        }
        DataType::Date32 => {
            let arr = col.as_any().downcast_ref::<Date32Array>().unwrap();
            serde_json::Value::String(arr.value(row).to_string())
        }
        DataType::Date64 => {
            let arr = col.as_any().downcast_ref::<Date64Array>().unwrap();
            serde_json::Value::String(arr.value(row).to_string())
        }
        DataType::Timestamp(_, _) => serde_json::Value::String(format!("{:?}", col.slice(row, 1))),
        _ => serde_json::Value::String(format!("{:?}", col.slice(row, 1))),
    }
}

fn resolve_env_u64(env_name: &str, default_val: u64) -> u64 {
    std::env::var(env_name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(default_val)
}

async fn refresh_startup_knowledge_graph(
    knowledge_graph: &knowledge::SharedKnowledgeGraph,
    engine: &engine::MiracleEngine,
    nucleus_system: &nucleus::NucleusSystem,
    graph_db: &graph::GraphDb,
    fulltext_manager: &fulltext::FullTextIndexManager,
    vector_manager: Option<&vector::VectorIndexManager>,
    lineage_manager: Option<&lineage::LineageManager>,
) -> knowledge::RebuildStats {
    let mut snapshot = build_startup_knowledge_snapshot(engine, fulltext_manager).await;
    let sample_limit = resolve_env_u64(
        "MIRACLEDB_SAMPLE_LIMIT",
        STARTUP_LANCE_EMBEDDING_LIMIT as u64,
    ) as usize;
    if let Some(vectors) = vector_manager {
        snapshot
            .embeddings
            .extend(vectors.snapshot_embeddings(sample_limit).await);
    }
    if let Some(lineage) = lineage_manager {
        snapshot.include_lineage(lineage).await;
    }
    let schema_count = snapshot.schemas.len();
    let sql_row_count = snapshot.sql_rows.len();
    let tantivy_doc_count = snapshot.tantivy_docs.len();
    let lance_embedding_count = snapshot.embeddings.len();
    let lineage_node_count = snapshot.lineage_nodes.len();
    snapshot.include_nucleus(nucleus_system).await;
    snapshot.include_graph(graph_db).await;

    let graph = knowledge::KnowledgeGraph::project(&snapshot);
    let stats = knowledge::RebuildStats {
        entity_count: graph.entity_count(),
        edge_count: graph.edge_count(),
        ontology_entity_types: graph.ontology().entity_types.len(),
        ontology_relations: graph.ontology().relations.len(),
        rebuilt_at: chrono::Utc::now().timestamp(),
    };
    knowledge_graph.replace(graph).await;

    info!(
        "Startup knowledge graph rebuilt (entities: {}, edges: {}, ontology_types: {}, ontology_relations: {}, schemas: {}, sql_rows: {}, tantivy_docs: {}, lance_embeddings: {}, lineage_nodes: {})",
        stats.entity_count,
        stats.edge_count,
        stats.ontology_entity_types,
        stats.ontology_relations,
        schema_count,
        sql_row_count,
        tantivy_doc_count,
        lance_embedding_count,
        lineage_node_count,
    );

    stats
}

struct LiveKnowledgeRebuilder {
    knowledge_graph: knowledge::SharedKnowledgeGraph,
    engine: std::sync::Arc<engine::MiracleEngine>,
    nucleus_system: std::sync::Arc<nucleus::NucleusSystem>,
    graph_db: std::sync::Arc<graph::GraphDb>,
    fulltext_manager: std::sync::Arc<fulltext::FullTextIndexManager>,
    vector_manager: std::sync::Arc<vector::VectorIndexManager>,
    lineage_manager: std::sync::Arc<lineage::LineageManager>,
}

#[async_trait::async_trait]
impl knowledge::KnowledgeRebuilder for LiveKnowledgeRebuilder {
    async fn rebuild(&self) -> knowledge::RebuildStats {
        refresh_startup_knowledge_graph(
            &self.knowledge_graph,
            self.engine.as_ref(),
            self.nucleus_system.as_ref(),
            self.graph_db.as_ref(),
            self.fulltext_manager.as_ref(),
            Some(self.vector_manager.as_ref()),
            Some(self.lineage_manager.as_ref()),
        )
        .await
    }
}

async fn build_startup_knowledge_graph(
    engine: &engine::MiracleEngine,
    nucleus_system: &nucleus::NucleusSystem,
    graph_db: &graph::GraphDb,
    fulltext_manager: &fulltext::FullTextIndexManager,
    vector_manager: Option<&vector::VectorIndexManager>,
    lineage_manager: Option<&lineage::LineageManager>,
) -> knowledge::SharedKnowledgeGraph {
    let knowledge_graph = knowledge::SharedKnowledgeGraph::new(knowledge::KnowledgeGraph::new());
    refresh_startup_knowledge_graph(
        &knowledge_graph,
        engine,
        nucleus_system,
        graph_db,
        fulltext_manager,
        vector_manager,
        lineage_manager,
    )
    .await;
    knowledge_graph
}

async fn start_server(port: u16, pg_port: u16) -> Result<(), Box<dyn std::error::Error>> {
    info!("Starting MiracleDb - The Ultimate Database...");
    info!("Features: SQL + Document + Vector + Graph + TimeSeries + Realtime");

    // 2. Initialize Core Engine
    let engine = std::sync::Arc::new(engine::MiracleEngine::new().await?);
    info!("Core Engine initialized.");

    // 2.5 Initialize test tables for demo (if none exist)
    initialize_test_tables(engine.as_ref()).await?;

    // 3. Initialize Security Manager
    let security_mgr = security::SecurityManager::new();
    security_mgr.rbac.init_default_roles().await;
    info!("Security Manager initialized with default roles.");

    // 4. Initialize Advanced Modules
    let nucleus_system = std::sync::Arc::new(nucleus::NucleusSystem::new());
    engine.attach_nucleus(nucleus_system.clone()).await;
    let lineage_manager = std::sync::Arc::new(lineage::LineageManager::new());
    engine.attach_lineage(lineage_manager.clone()).await;
    let graph_db = std::sync::Arc::new(graph::GraphDb::new());
    let rlm_agent = std::sync::Arc::new(rlm::RecursiveAgent::new(
        nucleus_system.clone(),
        graph_db.clone(),
    ));
    rlm_agent.attach_engine(engine.clone()).await;

    // Initialize Log Engine for dashboard integration
    let log_engine: Option<std::sync::Arc<logs::LogEngine>> =
        match logs::LogEngine::new("./data/logs") {
            Ok(engine) => {
                info!("Log Engine initialized.");
                Some(std::sync::Arc::new(engine))
            }
            Err(e) => {
                info!("Log Engine not initialized (optional): {}", e);
                None
            }
        };

    info!("Advanced modules initialized (Nucleus + Graph + RLM).");

    // 4.5 Initialize Backup & Recovery System
    let backup_dir = PathBuf::from("./backups");
    let data_dir = "./data";

    let backup_manager =
        std::sync::Arc::new(backup::BackupManager::new(backup_dir.to_str().unwrap()));
    let recovery_manager = std::sync::Arc::new(recovery::RecoveryManager::new());
    let backup_scheduler = std::sync::Arc::new(backup::scheduler::BackupScheduler::new(
        backup_manager.clone(),
        data_dir.to_string(),
    ));

    // Start backup scheduler in background
    let scheduler_clone = backup_scheduler.clone();
    tokio::spawn(async move {
        scheduler_clone.start().await;
    });

    let backup_api_state = api::backup::BackupApiState {
        backup_manager,
        recovery_manager,
        backup_scheduler,
        data_dir: data_dir.to_string(),
    };

    info!("Backup & Recovery System initialized.");

    // 4.6 Initialize Vector Index Manager
    let vector_manager = std::sync::Arc::new(vector::VectorIndexManager::new(data_dir));
    info!("Vector Index Manager initialized.");

    // 4.7 Initialize Full-Text Index Manager
    let fulltext_manager =
        std::sync::Arc::new(fulltext::FullTextIndexManager::new("./data/fulltext"));
    info!("Full-Text Index Manager initialized.");

    // 4.8 Initialize Notification Manager
    let (notification_manager, _notification_rx) = notification::NotificationManager::new();
    let notification_manager = std::sync::Arc::new(notification_manager);
    info!("Notification Manager initialized.");

    // Register Prometheus metrics
    if let Err(e) = observability::metrics::MetricsCollector::register_default_metrics() {
        info!("Metrics already registered: {}", e);
    }

    // 5. Initialize API Server
    let sse_manager = std::sync::Arc::new(api::sse::SSEManager::default());
    let knowledge_graph = build_startup_knowledge_graph(
        engine.as_ref(),
        nucleus_system.as_ref(),
        graph_db.as_ref(),
        fulltext_manager.as_ref(),
        Some(vector_manager.as_ref()),
        Some(lineage_manager.as_ref()),
    )
    .await;
    rlm_agent
        .attach_why(std::sync::Arc::new(api::why::KnowledgeWalk::new(
            knowledge_graph.clone(),
        )))
        .await;

    // Optional periodic log anomaly detection -> Nucleus signals
    let anomaly_interval_secs = resolve_env_u64("MIRACLEDB_ANOMALY_INTERVAL_SECS", 60);
    if anomaly_interval_secs > 0 {
        if let Some(ref le) = log_engine {
            let le_bg = le.clone();
            let nuc_bg = nucleus_system.clone();
            tokio::spawn(async move {
                let mut ticker =
                    tokio::time::interval(std::time::Duration::from_secs(anomaly_interval_secs));
                ticker.tick().await; // skip immediate startup tick
                loop {
                    ticker.tick().await;
                    let anomalies = le_bg.detect_and_signal_anomalies(100, nuc_bg.as_ref()).await;
                    if !anomalies.is_empty() {
                        info!(
                            "Background log anomaly check signaled {} anomalous entries",
                            anomalies.len()
                        );
                    }
                }
            });
        }
    }

    let live_rebuilder: std::sync::Arc<dyn knowledge::KnowledgeRebuilder> =
        std::sync::Arc::new(LiveKnowledgeRebuilder {
            knowledge_graph: knowledge_graph.clone(),
            engine: engine.clone(),
            nucleus_system: nucleus_system.clone(),
            graph_db: graph_db.clone(),
            fulltext_manager: fulltext_manager.clone(),
            vector_manager: vector_manager.clone(),
            lineage_manager,
        });

    let debounce_ms = resolve_env_u64("MIRACLEDB_KNOWLEDGE_DEBOUNCE_MS", 50);

    // Debounced multi-source refresh pipeline (Nucleus + SQL mutations + Tantivy/Vector writes)
    let (knowledge_refresh_tx, knowledge_refresh_rx) = tokio::sync::mpsc::channel::<()>(64);
    {
        let mut nucleus_rx = nucleus_system.subscribe();
        let tx = knowledge_refresh_tx.clone();
        tokio::spawn(async move {
            loop {
                match nucleus_rx.recv().await {
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        let _ = tx.try_send(());
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }
    {
        let mut sql_rx = engine.subscribe_mutations();
        let tx = knowledge_refresh_tx.clone();
        tokio::spawn(async move {
            loop {
                match sql_rx.recv().await {
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        let _ = tx.try_send(());
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }
    {
        let rebuilder_for_loop = live_rebuilder.clone();
        tokio::spawn(async move {
            knowledge::run_debounced_refresh(
                knowledge_refresh_rx,
                std::time::Duration::from_millis(debounce_ms),
                move || {
                    let rebuilder = rebuilder_for_loop.clone();
                    async move {
                        let _ = rebuilder.rebuild().await;
                    }
                },
            )
            .await;
        });
    }

    let app = api::router(
        engine.clone(),
        sse_manager,
        nucleus_system,
        graph_db,
        Some(knowledge_graph),
        Some(live_rebuilder),
        Some(knowledge_refresh_tx),
        rlm_agent,
        std::sync::Arc::new(security_mgr),
        log_engine,
        Some(backup_api_state),
        vector_manager,
        fulltext_manager,
        notification_manager,
    );

    // 5. Start Server with TLS (if configured)
    // Check if SSL keys exist, otherwise fall back to HTTP (or generate self-signed for dev)
    let cert_path = PathBuf::from("cert.pem");
    let key_path = PathBuf::from("key.pem");

    // 5.5 Start PostgreSQL wire protocol server (pgwire) when enabled
    if pg_port > 0 {
        let pg_addr = format!("0.0.0.0:{}", pg_port);
        let pg_addr_log = pg_addr.clone();
        let mut pg_server = protocol::postgres::PgServer::new(&pg_addr, engine.clone());
        if let Some(tls) = protocol::postgres::build_tls_acceptor(Some(&cert_path), Some(&key_path))
        {
            pg_server = pg_server.with_tls(tls);
        }
        tokio::spawn(async move {
            if let Err(e) = pg_server.start().await {
                warn!("PostgreSQL wire server failed on {}: {}", pg_addr, e);
            }
        });
        info!("PostgreSQL wire protocol server spawning on {}", pg_addr_log);
    } else {
        info!("PostgreSQL wire protocol server disabled (--pg-port 0)");
    }

    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], port));
    info!("MiracleDb listening on {}", addr);

    info!("API Endpoints:");
    info!("  - REST: https://{}/api/v1/", addr);
    info!("  - GraphQL: https://{}/graphql", addr);
    info!("  - WebSocket CDC: wss://{}/ws/events", addr);
    info!("  - SSE: https://{}/events/stream", addr);
    info!("  - MCP: https://{}/mcp/", addr);
    info!("  - Health: https://{}/health", addr);
    info!("  - Metrics: https://{}/metrics", addr);

    if cert_path.exists() && key_path.exists() {
        info!("SSL/TLS Enabled using cert.pem and key.pem");
        let config =
            axum_server::tls_rustls::RustlsConfig::from_pem_file(cert_path, key_path).await?;

        axum_server::bind_rustls(addr, config)
            .serve(app.into_make_service())
            .await?;
    } else {
        info!("WARNING: SSL keys not found (cert.pem, key.pem). Starting in HTTP mode (INSECURE).");
        info!("To enable TLS, place cert.pem and key.pem in the working directory.");
        let listener = TcpListener::bind(&addr).await?;
        axum::serve(listener, app).await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tempfile::TempDir;

    #[tokio::test]
    async fn startup_knowledge_snapshot_includes_sql_rows_and_tantivy_docs() {
        // Seed SQL via MemTable: MiracleEngine SQL INSERT does not persist into a
        // harvestable provider unless collected into a writable table path.
        let engine = engine::MiracleEngine::new().await.unwrap();
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("title", DataType::Utf8, false),
            Field::new("body", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["Alpha", "Orbit"])),
                Arc::new(StringArray::from(vec![
                    "warm apple pie note",
                    "orbital mechanics memo",
                ])),
            ],
        )
        .unwrap();
        let mem_table = MemTable::try_new(arrow_schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("docs", Arc::new(mem_table))
            .unwrap();

        let temp_dir = TempDir::new().unwrap();
        let fulltext_manager = fulltext::FullTextIndexManager::new(temp_dir.path().to_str().unwrap());
        fulltext_manager
            .create_index(
                "docs",
                fulltext::FullTextIndexConfig {
                    fields: vec!["body".to_string()],
                    ..Default::default()
                },
            )
            .unwrap();
        let mut first = HashMap::new();
        first.insert("body".to_string(), "warm apple pie note".to_string());
        fulltext_manager.add_document("docs", "pie", &first).unwrap();
        let mut second = HashMap::new();
        second.insert("body".to_string(), "orbital mechanics memo".to_string());
        fulltext_manager.add_document("docs", "orbit", &second).unwrap();
        fulltext_manager.commit("docs").unwrap();

        let snapshot = build_startup_knowledge_snapshot(&engine, &fulltext_manager).await;
        assert!(
            snapshot.sql_rows.iter().any(|row| {
                row.table == "docs"
                    && row.row.as_object().is_some_and(|object| {
                        object.get("title") == Some(&serde_json::json!("Alpha"))
                    })
            }),
            "expected SQL harvest to include docs/Alpha; got {:?}",
            snapshot.sql_rows
        );
        assert!(
            snapshot
                .tantivy_docs
                .iter()
                .any(|doc| doc.index == "docs" && doc.doc_id == "pie" && doc.fields["body"] == "warm apple pie note")
        );
        assert!(
            snapshot
                .tantivy_docs
                .iter()
                .any(|doc| doc.index == "docs" && doc.doc_id == "orbit")
        );
    }

    #[tokio::test]
    async fn live_rebuilder_surfaces_causal_signals_and_ontology() {
        use crate::api::why::WhyWalk;
        use crate::engine::{MaskType, MaskingPolicy};
        use crate::knowledge::KnowledgeRebuilder;

        let engine = Arc::new(engine::MiracleEngine::new().await.unwrap());
        let nucleus_system = Arc::new(nucleus::NucleusSystem::new());
        engine.attach_nucleus(nucleus_system.clone()).await;

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("email", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["secret@example.com"])),
            ],
        )
        .unwrap();
        let mem_table = MemTable::try_new(arrow_schema, vec![vec![batch]]).unwrap();
        engine
            .ctx
            .register_table("customers", Arc::new(mem_table))
            .unwrap();

        engine
            .compliance_manager
            .add_masking_policy(MaskingPolicy {
                name: "mask_customer_email".to_string(),
                column: "email".to_string(),
                table: "customers".to_string(),
                mask_type: MaskType::Full,
                exempt_roles: vec!["admin".to_string()],
            })
            .await;

        // Anonymous query is denied and emits a high-spin causal signal into Nucleus
        let denied = engine.query("SELECT email FROM customers").await;
        assert!(denied.is_err());

        let temp_dir = TempDir::new().unwrap();
        let fulltext_manager = Arc::new(fulltext::FullTextIndexManager::new(
            temp_dir.path().to_str().unwrap(),
        ));
        let vector_dir = TempDir::new().unwrap();
        let vector_manager = Arc::new(vector::VectorIndexManager::new(
            vector_dir.path().to_str().unwrap(),
        ));
        let graph_db = Arc::new(graph::GraphDb::new());
        let lineage_manager = Arc::new(lineage::LineageManager::new());
        engine.attach_lineage(lineage_manager.clone()).await;
        let knowledge_graph = knowledge::SharedKnowledgeGraph::new(knowledge::KnowledgeGraph::new());

        let rebuilder = LiveKnowledgeRebuilder {
            knowledge_graph: knowledge_graph.clone(),
            engine: engine.clone(),
            nucleus_system: nucleus_system.clone(),
            graph_db,
            fulltext_manager,
            vector_manager,
            lineage_manager,
        };

        let stats = rebuilder.rebuild().await;
        assert!(stats.entity_count >= 1);
        assert!(stats.ontology_entity_types >= 1);

        let walk = api::why::KnowledgeWalk::new(knowledge_graph.clone());
        let attention = walk.attention(0.5).await;
        assert!(
            attention.iter().any(|card| {
                card.which.id == "nucleus:signal:compliance:customers"
                    && card.why.spin >= 0.85
                    && card
                        .why
                        .cause
                        .as_ref()
                        .is_some_and(|c| c.source == nucleus::CauseSource::Sql)
            }),
            "expected compliance denial signal in /api/why/attention; got {:?}",
            attention
        );

        let ontology = knowledge_graph.ontology().await;
        assert!(ontology
            .entity_types
            .iter()
            .any(|t| t.name == "customers"));
    }

    #[test]
    fn resolve_pg_port_precedence_and_disable() {
        // Default when neither CLI flag nor env var is provided
        assert_eq!(resolve_pg_port(None, None), 5432);
        // Invalid or empty env var falls back to default 5432
        assert_eq!(resolve_pg_port(None, Some("not-a-port")), 5432);
        assert_eq!(resolve_pg_port(None, Some("")), 5432);
        // Env var overrides default
        assert_eq!(resolve_pg_port(None, Some("6432")), 6432);
        // Env var 0 disables PG wire server
        assert_eq!(resolve_pg_port(None, Some("0")), 0);
        // CLI flag takes precedence over env var
        assert_eq!(resolve_pg_port(Some(5433), Some("6432")), 5433);
        // CLI flag 0 disables PG wire server even when env var is set
        assert_eq!(resolve_pg_port(Some(0), Some("6432")), 0);

        // Verify clap CLI parsing for --pg-port
        let parsed = Cli::try_parse_from(["miracledb", "start", "--port", "9090", "--pg-port", "0"])
            .expect("CLI start with --pg-port 0 should parse");
        match parsed.command {
            Some(Commands::Start { port, pg_port }) => {
                assert_eq!(port, 9090);
                assert_eq!(pg_port, Some(0));
            }
            _ => panic!("expected Commands::Start"),
        }
    }
}
