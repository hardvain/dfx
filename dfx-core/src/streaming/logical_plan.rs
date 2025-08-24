use datafusion::common::{DFSchemaRef, Result};
use datafusion::logical_expr::{
    Expr, LogicalPlan, UserDefinedLogicalNodeCore,
};
use std::fmt;
use std::hash::Hash;
use std::sync::Arc;

/// Window type for streaming window operations
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum WindowType {
    /// Tumbling window with fixed duration
    Tumbling {
        window_duration_ms: i64,
    },
    /// Sliding window with window and slide durations
    Sliding {
        window_duration_ms: i64,
        slide_duration_ms: i64,
    },
    /// Session window with gap duration
    Session {
        gap_duration_ms: i64,
    },
}

/// Logical plan node for streaming window operations
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StreamingWindowNode {
    /// Input logical plan
    pub input: Arc<LogicalPlan>,
    /// Window type
    pub window_type: WindowType,
    /// Time column expression
    pub time_column: Expr,
    /// Grouping expressions (for keyed windows)
    pub group_expr: Vec<Expr>,
    /// Aggregate expressions
    pub aggr_expr: Vec<Expr>,
    /// Output schema
    pub schema: DFSchemaRef,
}

impl StreamingWindowNode {
    /// Create a new streaming window node
    pub fn try_new(
        input: Arc<LogicalPlan>,
        window_type: WindowType,
        time_column: Expr,
        group_expr: Vec<Expr>,
        aggr_expr: Vec<Expr>,
    ) -> Result<Self> {
        // Build output schema with window columns and aggregates
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use datafusion::common::DFSchema;
        
        let mut fields = vec![
            Field::new("window_start", DataType::Timestamp(TimeUnit::Millisecond, None), false),
            Field::new("window_end", DataType::Timestamp(TimeUnit::Millisecond, None), false),
        ];
        
        // Add group by fields from input schema
        let input_schema = input.schema();
        for expr in &group_expr {
            if let Expr::Column(col) = expr {
                if let Ok(field) = input_schema.field_from_column(col) {
                    fields.push(field.field().clone());
                }
            }
        }
        
        // Add aggregate result fields
        for (i, _aggr) in aggr_expr.iter().enumerate() {
            // Create aggregate output fields
            fields.push(Field::new(
                format!("agg_{}", i),
                DataType::Int64, // Default to Int64 for aggregates
                true,
            ));
        }
        
        let arrow_schema = Schema::new(fields);
        let schema = Arc::new(DFSchema::try_from(arrow_schema)?);
        
        Ok(Self {
            input,
            window_type,
            time_column,
            group_expr,
            aggr_expr,
            schema,
        })
    }
    
    /// Get window duration in milliseconds
    pub fn window_duration_ms(&self) -> i64 {
        match &self.window_type {
            WindowType::Tumbling { window_duration_ms } => *window_duration_ms,
            WindowType::Sliding { window_duration_ms, .. } => *window_duration_ms,
            WindowType::Session { gap_duration_ms } => *gap_duration_ms,
        }
    }
}

impl PartialOrd for StreamingWindowNode {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        // Compare based on window type, then group expressions count, then aggregate count
        match self.window_type.partial_cmp(&other.window_type) {
            Some(std::cmp::Ordering::Equal) => {
                match self.group_expr.len().partial_cmp(&other.group_expr.len()) {
                    Some(std::cmp::Ordering::Equal) => {
                        self.aggr_expr.len().partial_cmp(&other.aggr_expr.len())
                    }
                    other => other,
                }
            }
            other => other,
        }
    }
}

impl UserDefinedLogicalNodeCore for StreamingWindowNode {
    fn name(&self) -> &str {
        "StreamingWindow"
    }
    
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    
    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }
    
    fn expressions(&self) -> Vec<Expr> {
        let mut exprs = vec![self.time_column.clone()];
        exprs.extend(self.group_expr.clone());
        exprs.extend(self.aggr_expr.clone());
        exprs
    }
    
    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "StreamingWindow: type={:?}, time_col={}, groups={}, aggrs={}",
            self.window_type,
            self.time_column,
            self.group_expr.len(),
            self.aggr_expr.len()
        )
    }
    
    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        assert_eq!(inputs.len(), 1, "StreamingWindow expects 1 input");
        
        let time_column = exprs[0].clone();
        let group_expr = exprs[1..1 + self.group_expr.len()].to_vec();
        let aggr_expr = exprs[1 + self.group_expr.len()..].to_vec();
        
        Ok(Self {
            input: Arc::new(inputs[0].clone()),
            window_type: self.window_type.clone(),
            time_column,
            group_expr,
            aggr_expr,
            schema: self.schema.clone(),
        })
    }
}