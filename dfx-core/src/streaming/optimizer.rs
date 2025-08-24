use crate::streaming::logical_plan::{StreamingWindowNode, WindowType};
use datafusion::common::Result;
use datafusion::logical_expr::{
    Aggregate, Extension, LogicalPlan, Expr,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use std::sync::Arc;

/// Optimizer rule that rewrites aggregate plans to use streaming window operators
/// when appropriate (i.e., when the input contains streaming sources)
#[derive(Debug)]
pub struct StreamingWindowRewriter {
    /// Whether to enable streaming rewrites
    enabled: bool,
}

impl Default for StreamingWindowRewriter {
    fn default() -> Self {
        Self { enabled: true }
    }
}

impl StreamingWindowRewriter {
    pub fn new(enabled: bool) -> Self {
        Self { enabled }
    }
    
    /// Check if a plan contains streaming sources
    fn has_streaming_source(&self, plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::TableScan(scan) => {
                // Check if the table is registered as a streaming provider
                use crate::streaming::table_provider::is_streaming_provider;
                is_streaming_provider(&scan.table_name.to_string())
            }
            _ => {
                // Recursively check inputs
                plan.inputs().iter().any(|input| self.has_streaming_source(input))
            }
        }
    }
    
    /// Extract window information from DATE_BIN expression
    fn extract_window_info(&self, expr: &Expr) -> Option<(WindowType, Expr)> {
        if let Expr::ScalarFunction(func) = expr {
            if func.func.name() == "date_bin" && func.args.len() >= 2 {
                // First arg is interval, second is timestamp column
                let time_column = func.args[1].clone();
                
                // Parse the interval from the first argument
                let window_duration_ms = self.parse_interval_expr(&func.args[0]);
                
                let window_type = WindowType::Tumbling {
                    window_duration_ms,
                };
                
                return Some((window_type, time_column));
            }
        }
        None
    }
    
    /// Parse interval expression to milliseconds
    fn parse_interval_expr(&self, expr: &Expr) -> i64 {
        // Parse interval literals
        if let Expr::Literal(lit) = expr {
            use datafusion::scalar::ScalarValue;
            match lit {
                ScalarValue::IntervalDayTime(Some(val)) => {
                    // IntervalDayTime is stored as (days, milliseconds)
                    let days = (*val >> 32) as i32;
                    let millis = *val as i32;
                    (days as i64 * 24 * 60 * 60 * 1000) + millis as i64
                }
                ScalarValue::IntervalYearMonth(Some(months)) => {
                    // Approximate: 1 month = 30 days
                    *months as i64 * 30 * 24 * 60 * 60 * 1000
                }
                ScalarValue::IntervalMonthDayNano(Some(val)) => {
                    // Extract milliseconds from the interval
                    // Format: months (32 bits) | days (32 bits) | nanoseconds (64 bits)
                    let months = (*val >> 96) as i32;
                    let days = (*val >> 64) as i32;
                    let nanos = *val as i64;
                    
                    let millis_from_months = months as i64 * 30 * 24 * 60 * 60 * 1000;
                    let millis_from_days = days as i64 * 24 * 60 * 60 * 1000;
                    let millis_from_nanos = nanos / 1_000_000;
                    
                    millis_from_months + millis_from_days + millis_from_nanos
                }
                _ => 60000, // Default to 1 minute if we can't parse
            }
        } else {
            60000 // Default to 1 minute for non-literal expressions
        }
    }
    
    /// Rewrite an aggregate plan to use streaming windows
    fn rewrite_aggregate(&self, aggregate: &Aggregate) -> Result<LogicalPlan> {
        // Check if this is a time-based aggregation
        let mut window_info = None;
        let mut other_groups = Vec::new();
        
        for group_expr in &aggregate.group_expr {
            if let Some(info) = self.extract_window_info(group_expr) {
                window_info = Some(info);
            } else {
                other_groups.push(group_expr.clone());
            }
        }
        
        if let Some((window_type, time_column)) = window_info {
            // Create streaming window node
            let node = StreamingWindowNode::try_new(
                Arc::new(aggregate.input.as_ref().clone()),
                window_type,
                time_column,
                other_groups,
                aggregate.aggr_expr.clone(),
            )?;
            
            Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(node),
            }))
        } else {
            // No time-based grouping, keep original aggregate
            Ok(LogicalPlan::Aggregate(aggregate.clone()))
        }
    }
}

impl OptimizerRule for StreamingWindowRewriter {
    fn name(&self) -> &str {
        "streaming_window_rewriter"
    }
    
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<datafusion::common::tree_node::Transformed<LogicalPlan>> {
        use datafusion::common::tree_node::Transformed;
        
        if !self.enabled {
            return Ok(Transformed::no(plan));
        }
        
        match plan {
            LogicalPlan::Aggregate(ref aggregate) => {
                // Only rewrite if input has streaming sources
                if self.has_streaming_source(&aggregate.input) {
                    Ok(Transformed::yes(self.rewrite_aggregate(aggregate)?))
                } else {
                    Ok(Transformed::no(plan))
                }
            }
            _ => {
                // For other plan types, return as-is
                // The DataFusion optimizer framework will handle recursive application
                Ok(Transformed::no(plan))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::*;
    
    #[test]
    fn test_streaming_detection() {
        let rewriter = StreamingWindowRewriter::default();
        
        // Create a simple table scan plan
        let ctx = SessionContext::new();
        let df = ctx.read_empty().unwrap();
        let plan = df.into_optimized_plan().unwrap();
        
        // Should not detect streaming in empty plan
        assert!(!rewriter.has_streaming_source(&plan));
    }
}