//! DfxFrame implementation - wrapper around DataFusion's DataFrame

use super::error::DfxResult;
use arrow::array::{ArrayRef, RecordBatch};
use arrow::datatypes::SchemaRef;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::TableProvider;
use datafusion::common::DFSchema;
use datafusion::dataframe::{DataFrame, DataFrameWriteOptions};
use datafusion::execution::context::{SessionContext, SessionState, TaskContext};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::{col, Expr, JoinType, LogicalPlan, SortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::*;
use datafusion::common::{ParamValues, UnnestOptions};
use datafusion::logical_expr::ExplainOption;
use datafusion::logical_expr::registry::FunctionRegistry;
use std::sync::Arc;

/// Execution mode for DfxFrame operations
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionMode {
    /// Query mode - for analytical queries on bounded data
    Query,
    /// ETL mode - for batch data transformation
    ETL,
    /// Streaming mode - for unbounded data processing
    Streaming,
}

/// DfxFrame - A wrapper around DataFusion's DataFrame
/// 
/// Provides a consistent API for query operations across different execution modes
pub struct DfxFrame {
    /// The underlying DataFusion DataFrame
    df: DataFrame,
    
    /// Reference to the session context
    ctx: Arc<SessionContext>,
    
    /// Execution mode
    mode: ExecutionMode,
}

impl DfxFrame {
    /// Create a new DfxFrame from a DataFrame
    pub fn new(df: DataFrame, ctx: Arc<SessionContext>) -> Self {
        Self {
            df,
            ctx,
            mode: ExecutionMode::Query,
        }
    }
    
    /// Create a new DfxFrame with a specific execution mode
    pub fn with_mode(df: DataFrame, ctx: Arc<SessionContext>, mode: ExecutionMode) -> Self {
        Self {
            df,
            ctx,
            mode,
        }
    }
    
    /// Get the execution mode
    pub fn mode(&self) -> ExecutionMode {
        self.mode
    }
    
    /// Get the underlying DataFrame
    pub fn inner(&self) -> &DataFrame {
        &self.df
    }
    
    /// Get the session context
    pub fn context(&self) -> Arc<SessionContext> {
        self.ctx.clone()
    }
    
    // ========================================================================
    // Reading Methods
    // ========================================================================
    
    /// Read a Parquet file or files
    pub async fn read_parquet(
        ctx: Arc<SessionContext>,
        path: &str,
    ) -> DfxResult<Self> {
        let df = ctx.read_parquet(path, ParquetReadOptions::default()).await?;
        Ok(Self::new(df, ctx))
    }
    
    /// Read a CSV file or files
    pub async fn read_csv(
        ctx: Arc<SessionContext>,
        path: &str,
    ) -> DfxResult<Self> {
        let df = ctx.read_csv(path, CsvReadOptions::default()).await?;
        Ok(Self::new(df, ctx))
    }
    
    /// Read a JSON file or files
    pub async fn read_json(
        ctx: Arc<SessionContext>,
        path: &str,
    ) -> DfxResult<Self> {
        let df = ctx.read_json(path, NdJsonReadOptions::default()).await?;
        Ok(Self::new(df, ctx))
    }
    
    /// Read from a registered table
    pub async fn from_table(
        ctx: Arc<SessionContext>,
        table_name: &str,
    ) -> DfxResult<Self> {
        let df = ctx.table(table_name).await?;
        Ok(Self::new(df, ctx))
    }
    
    // ========================================================================
    // Transformation Methods
    // ========================================================================
    
    /// Select columns or expressions
    pub fn select(self, exprs: Vec<Expr>) -> DfxResult<Self> {
        let df = self.df.select(exprs)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Select columns by name
    pub fn select_columns(self, columns: &[&str]) -> DfxResult<Self> {
        let exprs: Vec<Expr> = columns.iter().map(|c| col(*c)).collect();
        self.select(exprs)
    }
    
    /// Filter rows based on a predicate
    pub fn filter(self, predicate: Expr) -> DfxResult<Self> {
        let df = self.df.filter(predicate)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Aggregate with group by and aggregate expressions
    pub fn aggregate(
        self,
        group_expr: Vec<Expr>,
        aggr_expr: Vec<Expr>,
    ) -> DfxResult<Self> {
        let df = self.df.aggregate(group_expr, aggr_expr)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Join with another DfxFrame
    pub fn join(
        self,
        right: DfxFrame,
        join_type: JoinType,
        left_cols: &[&str],
        right_cols: &[&str],
    ) -> DfxResult<Self> {
        let df = self.df.join(
            right.df,
            join_type,
            &left_cols.to_vec(),
            &right_cols.to_vec(),
            None,
        )?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Sort by expressions
    pub fn sort(self, exprs: Vec<SortExpr>) -> DfxResult<Self> {
        let df = self.df.sort(exprs)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Limit the number of rows
    pub fn limit(self, skip: usize, fetch: Option<usize>) -> DfxResult<Self> {
        let df = self.df.limit(skip, fetch)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Apply distinct to remove duplicates
    pub fn distinct(self) -> DfxResult<Self> {
        let df = self.df.distinct()?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Union with another DfxFrame
    pub fn union(self, other: DfxFrame) -> DfxResult<Self> {
        let df = self.df.union(other.df)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Union distinct with another DfxFrame
    pub fn union_distinct(self, other: DfxFrame) -> DfxResult<Self> {
        let df = self.df.union_distinct(other.df)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Intersect with another DfxFrame
    pub fn intersect(self, other: DfxFrame) -> DfxResult<Self> {
        let df = self.df.intersect(other.df)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Except (difference) with another DfxFrame
    pub fn except(self, other: DfxFrame) -> DfxResult<Self> {
        let df = self.df.except(other.df)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    // ========================================================================
    // Data Manipulation Methods
    // ========================================================================
    
    /// Drop specified columns
    pub fn drop_columns(self, columns: &[&str]) -> DfxResult<Self> {
        let df = self.df.drop_columns(columns)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Add or replace a column with an expression
    pub fn with_column(self, name: &str, expr: Expr) -> DfxResult<Self> {
        let df = self.df.with_column(name, expr)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Rename a column
    pub fn with_column_renamed(self, old_name: &str, new_name: &str) -> DfxResult<Self> {
        let df = self.df.with_column_renamed(old_name, new_name)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Unnest array/struct columns
    pub fn unnest_columns(self, columns: &[&str]) -> DfxResult<Self> {
        let df = self.df.unnest_columns(columns)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Unnest columns with options
    pub fn unnest_columns_with_options(
        self,
        columns: &[&str],
        options: UnnestOptions,
    ) -> DfxResult<Self> {
        let df = self.df.unnest_columns_with_options(columns, options)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Fill null values with the given value
    pub fn fill_null(&self, value: datafusion::scalar::ScalarValue, columns: Vec<String>) -> DfxResult<Self> {
        let df = self.df.clone().fill_null(value, columns)?;
        Ok(Self {
            df,
            ctx: self.ctx.clone(),
            mode: self.mode,
        })
    }
    
    /// Give the dataframe an alias
    pub fn alias(self, alias: &str) -> DfxResult<Self> {
        let df = self.df.alias(alias)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    // ========================================================================
    // Advanced Query Methods
    // ========================================================================
    
    /// Apply window functions
    pub fn window(self, window_exprs: Vec<Expr>) -> DfxResult<Self> {
        let df = self.df.window(window_exprs)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Distinct on specific columns
    pub fn distinct_on(self, on_expr: Vec<Expr>, select_expr: Vec<Expr>) -> DfxResult<Self> {
        let df = self.df.distinct_on(on_expr, select_expr, None)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Get statistical description of the dataframe
    pub async fn describe(self) -> DfxResult<Self> {
        let df = self.df.describe().await?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Sort by expressions (converts Expr to SortExpr)
    pub fn sort_by(self, expr: Vec<Expr>) -> DfxResult<Self> {
        let df = self.df.sort_by(expr)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Join with custom ON conditions
    pub fn join_on(
        self,
        right: DfxFrame,
        join_type: JoinType,
        on_exprs: Vec<Expr>,
    ) -> DfxResult<Self> {
        let df = self.df.join_on(right.df, join_type, on_exprs)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Repartition the dataframe
    pub fn repartition(self, partitioning_scheme: Partitioning) -> DfxResult<Self> {
        let df = self.df.repartition(partitioning_scheme)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    // ========================================================================
    // Set Operation Variants
    // ========================================================================
    
    /// Union matching column names
    pub fn union_by_name(self, other: DfxFrame) -> DfxResult<Self> {
        let df = self.df.union_by_name(other.df)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Distinct union by matching column names
    pub fn union_by_name_distinct(self, other: DfxFrame) -> DfxResult<Self> {
        let df = self.df.union_by_name_distinct(other.df)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Explicit distinct intersect
    pub fn intersect_distinct(self, other: DfxFrame) -> DfxResult<Self> {
        // Using intersect as it's already distinct by default
        let df = self.df.intersect(other.df)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Explicit distinct except
    pub fn except_distinct(self, other: DfxFrame) -> DfxResult<Self> {
        // Using except as it's already distinct by default
        let df = self.df.except(other.df)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    // ========================================================================
    // Execution Methods
    // ========================================================================
    
    /// Collect all results into memory
    pub async fn collect(&self) -> DfxResult<Vec<RecordBatch>> {
        let batches = self.df.clone().collect().await?;
        Ok(batches)
    }
    
    /// Show the first n rows (default 20)
    pub async fn show(&self) -> DfxResult<()> {
        self.df.clone().show().await?;
        Ok(())
    }
    
    /// Show the first n rows with a limit
    pub async fn show_limit(&self, limit: usize) -> DfxResult<()> {
        self.df.clone().show_limit(limit).await?;
        Ok(())
    }
    
    /// Write results to a Parquet file
    pub async fn write_parquet(
        self,
        path: &str,
    ) -> DfxResult<()> {
        self.df.write_parquet(
            path, 
            DataFrameWriteOptions::default(),
            None
        ).await?;
        Ok(())
    }
    
    /// Write results to a CSV file
    pub async fn write_csv(self, path: &str) -> DfxResult<()> {
        self.df.write_csv(
            path, 
            DataFrameWriteOptions::default(), 
            None
        ).await?;
        Ok(())
    }
    
    /// Write results to a JSON file
    pub async fn write_json(self, path: &str) -> DfxResult<()> {
        self.df.write_json(
            path, 
            DataFrameWriteOptions::default(), 
            None
        ).await?;
        Ok(())
    }
    
    /// Count the number of rows
    pub async fn count(&self) -> DfxResult<usize> {
        let count = self.df.clone().count().await?;
        Ok(count)
    }
    
    /// Execute and get a stream of results
    pub async fn execute_stream(&self) -> DfxResult<SendableRecordBatchStream> {
        let stream = self.df.clone().execute_stream().await?;
        Ok(stream)
    }
    
    /// Execute and get partitioned streams
    pub async fn execute_stream_partitioned(&self) -> DfxResult<Vec<SendableRecordBatchStream>> {
        let streams = self.df.clone().execute_stream_partitioned().await?;
        Ok(streams)
    }
    
    /// Collect results maintaining partitions
    pub async fn collect_partitioned(&self) -> DfxResult<Vec<Vec<RecordBatch>>> {
        let partitions = self.df.clone().collect_partitioned().await?;
        Ok(partitions)
    }
    
    /// Convert results to a formatted string
    pub async fn to_string(&self) -> DfxResult<String> {
        let batches = self.df.clone().collect().await?;
        let formatted = pretty_format_batches(&batches)?;
        Ok(formatted.to_string())
    }
    
    /// Create a physical execution plan
    pub async fn create_physical_plan(self) -> DfxResult<Arc<dyn ExecutionPlan>> {
        let plan = self.df.create_physical_plan().await?;
        Ok(plan)
    }
    
    /// Write to a registered table
    pub async fn write_table(
        self,
        table_name: &str,
        write_options: DataFrameWriteOptions,
    ) -> DfxResult<Vec<RecordBatch>> {
        let results = self.df.write_table(table_name, write_options).await?;
        Ok(results)
    }
    
    /// Get the task context
    pub fn task_ctx(&self) -> TaskContext {
        self.df.task_ctx()
    }
    
    // ========================================================================
    // Schema and Metadata Methods
    // ========================================================================
    
    /// Get the schema of this frame
    pub fn schema(&self) -> SchemaRef {
        self.df.schema().inner().clone()
    }
    
    /// Get the logical plan
    pub fn logical_plan(&self) -> &LogicalPlan {
        self.df.logical_plan()
    }
    
    /// Explain the query plan
    pub async fn explain(&self, verbose: bool, analyze: bool) -> DfxResult<Self> {
        let df = self.df.clone().explain(verbose, analyze)?;
        Ok(Self {
            df,
            ctx: self.ctx.clone(),
            mode: self.mode,
        })
    }
    
    /// Explain with custom options
    pub fn explain_with_options(self, option: ExplainOption) -> DfxResult<Self> {
        let df = self.df.explain_with_options(option)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Get the DataFrame schema (DFSchema)
    pub fn df_schema(&self) -> &DFSchema {
        self.df.schema()
    }
    
    // ========================================================================
    // Plan Access Methods
    // ========================================================================
    
    /// Decompose into SessionState and LogicalPlan
    pub fn into_parts(self) -> (SessionState, LogicalPlan) {
        self.df.into_parts()
    }
    
    /// Get the unoptimized logical plan
    pub fn into_unoptimized_plan(self) -> LogicalPlan {
        self.df.into_unoptimized_plan()
    }
    
    /// Get the optimized logical plan
    pub fn into_optimized_plan(self) -> DfxResult<LogicalPlan> {
        let plan = self.df.into_optimized_plan()?;
        Ok(plan)
    }
    
    /// Convert to a TableProvider for use as a view
    pub fn into_view(self) -> Arc<dyn TableProvider> {
        self.df.into_view()
    }
    
    // ========================================================================
    // Utility Methods
    // ========================================================================
    
    /// Cache the results of this DataFrame
    pub async fn cache(self) -> DfxResult<Self> {
        let df = self.df.cache().await?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Parse a SQL expression in the context of this DataFrame
    pub fn parse_sql_expr(&self, sql: &str) -> DfxResult<Expr> {
        let expr = self.df.parse_sql_expr(sql)?;
        Ok(expr)
    }
    
    /// Set parameter values for parameterized queries
    pub fn with_param_values(self, query_values: impl Into<ParamValues>) -> DfxResult<Self> {
        let df = self.df.with_param_values(query_values)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Get the function registry
    pub fn registry(&self) -> &dyn FunctionRegistry {
        self.df.registry()
    }
    
    /// Select expressions from strings (convenience method)
    pub fn select_exprs(self, exprs: &[&str]) -> DfxResult<Self> {
        // Convert strings to column expressions
        let expr_vec: Vec<Expr> = exprs.iter().map(|&s| col(s)).collect();
        let df = self.df.select(expr_vec)?;
        Ok(Self {
            df,
            ctx: self.ctx,
            mode: self.mode,
        })
    }
    
    /// Create a DfxFrame from columns
    pub fn from_columns(columns: Vec<(&str, ArrayRef)>) -> DfxResult<DataFrame> {
        let df = DataFrame::from_columns(columns)?;
        Ok(df)
    }
}

// Implement Clone for DfxFrame
impl Clone for DfxFrame {
    fn clone(&self) -> Self {
        Self {
            df: self.df.clone(),
            ctx: self.ctx.clone(),
            mode: self.mode,
        }
    }
}