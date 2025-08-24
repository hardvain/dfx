pub mod catalog;
pub mod engine;
pub mod frame;
pub mod query_manager;
pub mod streaming;
pub mod types;
pub mod udf;

// Re-export main types for convenience
pub use engine::DfxEngine;
pub use frame::{DfxError, DfxFrame, DfxResult, ExecutionMode};
pub use query_manager::{QueryManager, QueryManagerStats};
pub use types::*;

// Re-export UDF types and builders
pub use datafusion::logical_expr::{
    Accumulator, AggregateUDF, PartitionEvaluator, ScalarUDF, Volatility, WindowUDF,
};
pub use udf::builders::{
    create_aggregate_udf, create_scalar_udf, create_scalar_udf_with_volatility, create_window_udf,
};
pub use udf::{SimpleAggregateUDF, SimpleScalarUDF, SimpleWindowUDF, SumAccumulator};