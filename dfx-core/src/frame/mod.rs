//! DfxFrame API for query operations
//! 
//! This module provides a high-level API for working with DataFusion
//! through the DfxFrame abstraction.

mod error;
mod frame;

// Re-export main types
pub use error::{DfxError, DfxResult};
pub use frame::{DfxFrame, ExecutionMode};