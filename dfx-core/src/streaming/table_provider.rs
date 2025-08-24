use datafusion::datasource::TableProvider;
use std::any::Any;

/// Marker trait for streaming table providers
/// 
/// This trait identifies table providers that produce streaming data,
/// allowing the query optimizer to automatically use streaming operators
/// like watermark-based window functions.
pub trait StreamingTableProvider: TableProvider {
    /// Returns true if this table provides streaming data
    fn is_streaming(&self) -> bool {
        true
    }
    
    /// Optional: watermark column name
    /// 
    /// If provided, this column will be used for watermark generation.
    /// Otherwise, a default watermark strategy will be applied.
    fn watermark_column(&self) -> Option<&str> {
        None
    }
    
    /// Optional: event time column name
    /// 
    /// Specifies which column contains the event timestamp.
    /// If not provided, the first timestamp column will be used.
    fn event_time_column(&self) -> Option<&str> {
        None
    }
    
    /// Optional: idle time for watermark generation
    /// 
    /// How long to wait without new data before advancing watermark
    fn idle_time(&self) -> Option<std::time::Duration> {
        None
    }
}

use std::collections::HashMap;
use std::sync::{RwLock, OnceLock};

/// Global registry of streaming table providers
static STREAMING_PROVIDERS: OnceLock<RwLock<HashMap<String, bool>>> = OnceLock::new();

fn get_registry() -> &'static RwLock<HashMap<String, bool>> {
    STREAMING_PROVIDERS.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Register a table as a streaming provider
pub fn register_streaming_provider(table_name: &str) {
    let mut registry = get_registry().write().unwrap();
    registry.insert(table_name.to_string(), true);
}

/// Helper to check if a TableProvider is streaming
pub fn is_streaming_provider(table_name: &str) -> bool {
    let registry = get_registry().read().unwrap();
    registry.get(table_name).copied().unwrap_or(false)
}

/// Helper to check if a TableProvider is streaming by Any type
pub fn is_streaming_provider_by_type(_provider: &dyn Any) -> bool {
    // Check registry or use type inspection
    // Since we can't directly check trait implementation,
    // the caller should use is_streaming_provider with table name
    false
}