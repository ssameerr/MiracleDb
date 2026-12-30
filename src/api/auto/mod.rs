//! Auto-Generated API Module
//!
//! Automatically generates REST APIs for database tables with:
//! - Full CRUD operations
//! - Multiple search types (text, vector, semantic, SQL, range, geo)
//! - Automatic Swagger documentation
//! - Field-level permissions
//! - Relationship support

pub mod crud;
pub mod registry;
pub mod schema;
pub mod search;

pub use crud::CrudHandlers;
pub use registry::ApiRegistry;
pub use schema::{ColumnInfo, IndexInfo, TableSchema};
pub use search::{
    BatchVectorSearchRequest, BatchVectorSearchResponse, SearchHit, SearchRequest, SearchResponse,
    SearchType,
};
