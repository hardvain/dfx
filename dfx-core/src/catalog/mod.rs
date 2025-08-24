//! Catalog subsystem for DFX
//! 
//! This module provides a unified interface for various catalog systems.
//! Each catalog type is self-contained in its own module with:
//! - Extension trait for SessionContext
//! - CatalogProvider implementation
//! - Catalog-specific logic

// Catalog implementations - each is self-contained
pub mod filesystem;
pub mod glue;
pub mod hive;
pub mod iceberg;
pub mod memory;

// Shared types and traits
pub mod provider;
pub mod types;

// Re-export main types
pub use provider::{CatalogConfig, CatalogFactory, CatalogProvider, FileFormat};
pub use types::CatalogType;

// Re-export extension traits from each catalog module
pub use filesystem::FileSystemCatalogExt;
pub use glue::GlueCatalogExt;
pub use hive::HiveCatalogExt;
pub use iceberg::IcebergCatalogExt;
pub use memory::MemoryCatalogExt;

// Re-export catalog implementations
pub use filesystem::FileSystemCatalog;
pub use memory::InMemoryCatalog;