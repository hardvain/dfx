pub mod catalog;
pub mod engine;
pub mod frame;
pub mod query_manager;
pub mod types;

// Re-export main types for convenience
pub use engine::DfxEngine;
pub use frame::{DfxError, DfxFrame, DfxResult, ExecutionMode};
pub use query_manager::{QueryManager, QueryManagerStats};
pub use types::*;