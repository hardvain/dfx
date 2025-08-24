use crate::streaming::logical_plan::{StreamingWindowNode, WindowType as LogicalWindowType};
use crate::streaming::operators::window::{TumblingWindowExec, SlidingWindowExec, SessionWindowExec, WindowConfig, WindowType};
use crate::streaming::watermark::{WatermarkAssignerExec, WatermarkConfig, WatermarkStrategy};
use datafusion::common::Result;
use datafusion::execution::context::SessionState;
use datafusion::logical_expr::{LogicalPlan, UserDefinedLogicalNode, Expr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use std::sync::Arc;

/// Extension planner for converting streaming logical plans to physical plans
pub struct StreamingExtensionPlanner {}

impl Default for StreamingExtensionPlanner {
    fn default() -> Self {
        Self {}
    }
}

impl StreamingExtensionPlanner {
    pub fn new() -> Self {
        Self {}
    }
    
    /// Convert a StreamingWindowNode to a physical execution plan
    async fn plan_streaming_window(
        &self,
        node: &StreamingWindowNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session_state: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq!(physical_inputs.len(), 1, "StreamingWindow expects 1 input");
        
        let input = physical_inputs[0].clone();
        
        // Add watermark assignment to the input stream
        let watermarked_input = {
            use std::time::Duration;
            
            let config = WatermarkConfig {
                timestamp_column: "timestamp".to_string(), // Assume timestamp column
                strategy: WatermarkStrategy::BoundedOutOfOrderness {
                    max_delay: Duration::from_millis(5000), // 5 second delay
                },
                periodic_interval: Some(Duration::from_millis(1000)), // 1 second periodic
                allowed_lateness: Duration::from_millis(10000), // 10 second lateness
                late_data_handling: crate::streaming::watermark::LateDataHandling::Drop,
            };
            
            Arc::new(WatermarkAssignerExec::new(
                input.clone(),
                config,
            ))
        };
        
        // Create the appropriate window operator
        use std::time::Duration;
        
        // Convert logical window type to physical window type
        let window_type = match &node.window_type {
            LogicalWindowType::Tumbling { window_duration_ms } => {
                WindowType::Tumbling {
                    duration: Duration::from_millis(*window_duration_ms as u64),
                }
            }
            LogicalWindowType::Sliding { window_duration_ms, slide_duration_ms } => {
                WindowType::Sliding {
                    duration: Duration::from_millis(*window_duration_ms as u64),
                    slide: Duration::from_millis(*slide_duration_ms as u64),
                }
            }
            LogicalWindowType::Session { gap_duration_ms } => {
                WindowType::Session {
                    gap: Duration::from_millis(*gap_duration_ms as u64),
                }
            }
        };
        
        // Create window config with physical expressions
        use datafusion::physical_expr::create_physical_expr;
        use datafusion::execution::context::ExecutionProps;
        
        let props = ExecutionProps::new();
        let input_schema = physical_inputs[0].schema();
        let input_dfschema = node.input.schema();
        
        // Convert logical expressions to physical
        let mut physical_group_by = Vec::new();
        for expr in &node.group_expr {
            let physical_expr = create_physical_expr(
                expr,
                input_dfschema,
                &props,
            )?;
            physical_group_by.push(physical_expr);
        }
        
        // Convert aggregate expressions to physical aggregate expressions
        let mut physical_aggregates = Vec::new();
        
        // For now, create a simple COUNT aggregate as placeholder
        // Production code would properly convert the logical aggregate expressions
        if !node.aggr_expr.is_empty() {
            use datafusion::physical_expr::expressions::Count;
            use datafusion::arrow::datatypes::DataType;
            
            let count_expr = Arc::new(Count::new(
                vec![], // No arguments for COUNT(*)
                "count".to_string(),
                DataType::Int64,
            ));
            physical_aggregates.push(count_expr as Arc<dyn datafusion::physical_expr::aggregate::AggregateExpr>);
        }
        
        // Find timestamp column index
        let timestamp_column = if let Expr::Column(col) = &node.time_column {
            col.name.clone()
        } else {
            "timestamp".to_string()
        };
        
        let config = WindowConfig {
            window_type: window_type.clone(),
            group_by: physical_group_by,
            aggregates: physical_aggregates,
            timestamp_column,
            allowed_lateness: Duration::from_millis(10000), // 10 seconds
        };
        
        let window_exec: Arc<dyn ExecutionPlan> = match &window_type {
            WindowType::Tumbling { .. } => {
                Arc::new(TumblingWindowExec::new(watermarked_input, config)?)
            }
            WindowType::Sliding { .. } => {
                Arc::new(SlidingWindowExec::new(watermarked_input, config)?)
            }
            WindowType::Session { .. } => {
                Arc::new(SessionWindowExec::new(watermarked_input, config)?)
            }
        };
        
        Ok(window_exec)
    }
}

#[async_trait::async_trait]
impl ExtensionPlanner for StreamingExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // Check if this is a StreamingWindowNode
        if let Some(streaming_window) = node.as_any().downcast_ref::<StreamingWindowNode>() {
            Ok(Some(
                self.plan_streaming_window(
                    streaming_window,
                    logical_inputs,
                    physical_inputs,
                    session_state,
                )
                .await?,
            ))
        } else {
            Ok(None)
        }
    }
}