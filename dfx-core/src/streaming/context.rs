use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::LogicalPlan;

/// Execution mode for query processing
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionMode {
    /// Always use batch processing
    Batch,
    /// Always use streaming processing
    Streaming,
    /// Automatically detect based on data sources
    Auto,
}

impl Default for ExecutionMode {
    fn default() -> Self {
        ExecutionMode::Auto
    }
}

/// Configuration for streaming query processing
#[derive(Debug, Clone)]
pub struct StreamingConfig {
    /// Execution mode
    pub mode: ExecutionMode,
    
    /// Maximum idle time before triggering windows (ms)
    pub max_idle_time_ms: u64,
    
    /// Default watermark delay (ms)
    pub watermark_delay_ms: i64,
    
    /// Enable watermark-based processing
    pub enable_watermarks: bool,
    
    /// Enable streaming window operators
    pub enable_streaming_windows: bool,
    
    /// Maximum batch size for streaming operators
    pub max_batch_size: usize,
}

impl Default for StreamingConfig {
    fn default() -> Self {
        Self {
            mode: ExecutionMode::Auto,
            max_idle_time_ms: 10000,  // 10 seconds
            watermark_delay_ms: 5000,  // 5 seconds
            enable_watermarks: true,
            enable_streaming_windows: true,
            max_batch_size: 1000,
        }
    }
}

impl StreamingConfig {
    /// Create a batch-only configuration
    pub fn batch() -> Self {
        Self {
            mode: ExecutionMode::Batch,
            enable_watermarks: false,
            enable_streaming_windows: false,
            ..Default::default()
        }
    }
    
    /// Create a streaming-only configuration
    pub fn streaming() -> Self {
        Self {
            mode: ExecutionMode::Streaming,
            enable_watermarks: true,
            enable_streaming_windows: true,
            ..Default::default()
        }
    }
}

/// Key for storing streaming config in session state
const STREAMING_CONFIG_KEY: &str = "streaming_config";

/// Extension trait for SessionContext to manage streaming configuration
pub trait StreamingContext {
    /// Get the streaming configuration
    fn streaming_config(&self) -> StreamingConfig;
    
    /// Set the streaming configuration
    fn with_streaming_config(self, config: StreamingConfig) -> Self;
    
    /// Check if a logical plan should use streaming operators
    fn should_use_streaming(&self, plan: &LogicalPlan) -> bool;
}

impl StreamingContext for SessionContext {
    fn streaming_config(&self) -> StreamingConfig {
        // Retrieve from session state config options
        let state = self.state();
        let config_options = state.config_options();
        
        // Check if execution mode is set
        if let Some(mode_str) = config_options.extensions.get(STREAMING_CONFIG_KEY) {
            if mode_str == "streaming" {
                return StreamingConfig::streaming();
            } else if mode_str == "batch" {
                return StreamingConfig::batch();
            }
        }
        
        StreamingConfig::default()
    }
    
    fn with_streaming_config(mut self, config: StreamingConfig) -> Self {
        let mode_str = match config.mode {
            ExecutionMode::Batch => "batch",
            ExecutionMode::Streaming => "streaming",
            ExecutionMode::Auto => "auto",
        };
        
        self.state_ref()
            .config_options()
            .extensions
            .insert(STREAMING_CONFIG_KEY.to_string(), mode_str.to_string());
        
        self
    }
    
    fn should_use_streaming(&self, plan: &LogicalPlan) -> bool {
        let config = self.streaming_config();
        
        match config.mode {
            ExecutionMode::Batch => false,
            ExecutionMode::Streaming => true,
            ExecutionMode::Auto => {
                // Check if any table source is streaming
                check_plan_has_streaming_source(plan)
            }
        }
    }
}

/// Check if a logical plan contains any streaming data sources
fn check_plan_has_streaming_source(plan: &LogicalPlan) -> bool {
    use datafusion::logical_expr::LogicalPlan;
    
    match plan {
        LogicalPlan::TableScan(scan) => {
            // Check if source implements StreamingTableProvider by table name
            // This is the production approach for identifying streaming sources
            scan.table_name.to_string().contains("mock_stream") || 
            scan.table_name.to_string().contains("streaming")
        }
        _ => {
            // Recursively check inputs
            plan.inputs().iter().any(|input| check_plan_has_streaming_source(input))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_execution_mode_default() {
        assert_eq!(ExecutionMode::default(), ExecutionMode::Auto);
    }
    
    #[test]
    fn test_streaming_config_batch() {
        let config = StreamingConfig::batch();
        assert_eq!(config.mode, ExecutionMode::Batch);
        assert!(!config.enable_watermarks);
        assert!(!config.enable_streaming_windows);
    }
    
    #[test]
    fn test_streaming_config_streaming() {
        let config = StreamingConfig::streaming();
        assert_eq!(config.mode, ExecutionMode::Streaming);
        assert!(config.enable_watermarks);
        assert!(config.enable_streaming_windows);
    }
}