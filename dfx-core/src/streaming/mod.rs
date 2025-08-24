pub mod context;
pub mod logical_plan;
pub mod mock_source;
pub mod operators;
pub mod optimizer;
pub mod planner;
pub mod state;
pub mod table_provider;
pub mod watermark;

pub use context::{ExecutionMode, StreamingConfig, StreamingContext};
pub use logical_plan::{StreamingWindowNode, WindowType};
pub use mock_source::{MockStreamProvider, MockStreamConfig};
pub use operators::window::{TumblingWindowExec, SlidingWindowExec, SessionWindowExec};
pub use optimizer::StreamingWindowRewriter;
pub use planner::StreamingExtensionPlanner;
pub use table_provider::{
    StreamingTableProvider, is_streaming_provider, 
    is_streaming_provider_by_type, register_streaming_provider
};
pub use watermark::{
    Watermark, WatermarkConfig, WatermarkContext, 
    WatermarkAssignerExec, WatermarkStrategy,
    extract_watermark, attach_watermark, LateDataHandling,
};