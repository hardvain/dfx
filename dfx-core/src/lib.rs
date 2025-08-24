pub mod catalog;
pub mod engine;
pub mod query_manager;
pub mod types;

// Re-export main types for convenience
pub use engine::DfxEngine;
pub use query_manager::{QueryManager, QueryManagerStats};
pub use types::*;