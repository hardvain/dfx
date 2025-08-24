//! Error types for DfxFrame operations

use std::fmt;

/// Custom error type for DFX operations
#[derive(Debug)]
pub enum DfxError {
    /// DataFusion error
    DataFusion(datafusion::error::DataFusionError),
    
    /// Arrow error
    Arrow(arrow::error::ArrowError),
    
    /// I/O error
    Io(std::io::Error),
    
    /// Generic error with message
    Internal(String),
    
    /// Not implemented error
    NotImplemented(String),
}

impl fmt::Display for DfxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DfxError::DataFusion(e) => write!(f, "DataFusion error: {}", e),
            DfxError::Arrow(e) => write!(f, "Arrow error: {}", e),
            DfxError::Io(e) => write!(f, "I/O error: {}", e),
            DfxError::Internal(msg) => write!(f, "Internal error: {}", msg),
            DfxError::NotImplemented(feature) => write!(f, "Not implemented: {}", feature),
        }
    }
}

impl std::error::Error for DfxError {}

// Conversion from DataFusion errors
impl From<datafusion::error::DataFusionError> for DfxError {
    fn from(err: datafusion::error::DataFusionError) -> Self {
        DfxError::DataFusion(err)
    }
}

// Conversion from Arrow errors
impl From<arrow::error::ArrowError> for DfxError {
    fn from(err: arrow::error::ArrowError) -> Self {
        DfxError::Arrow(err)
    }
}

// Conversion from I/O errors
impl From<std::io::Error> for DfxError {
    fn from(err: std::io::Error) -> Self {
        DfxError::Io(err)
    }
}

/// Result type alias for DFX operations
pub type DfxResult<T> = Result<T, DfxError>;