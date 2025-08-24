use crate::frame::{DfxFrame, ExecutionMode};
use crate::query_manager::QueryManager;
use crate::udf::builders;
use anyhow::Result;
use arrow::array::ArrayRef;
use arrow::datatypes::DataType;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, PartitionEvaluator, ScalarUDF, Volatility, WindowUDF,
};
use datafusion::prelude::*;
use std::sync::Arc;

/// Main DFX execution engine
pub struct DfxEngine {
    ctx: Arc<SessionContext>,
    query_manager: Arc<QueryManager>,
    mode: ExecutionMode,
}

impl DfxEngine {
    /// Create a new DFX engine instance with default Query mode
    pub fn new() -> Result<Self> {
        Self::with_mode(ExecutionMode::Query)
    }

    /// Create a new DFX engine instance with specified mode
    pub fn with_mode(mode: ExecutionMode) -> Result<Self> {
        let config = SessionConfig::new()
            .with_information_schema(true)
            .with_batch_size(8192)
            .with_target_partitions(num_cpus::get());

        let ctx = Arc::new(SessionContext::new_with_config(config));
        let query_manager = Arc::new(QueryManager::new());

        Ok(Self {
            ctx,
            query_manager,
            mode,
        })
    }

    /// Create engine with custom query manager
    pub fn with_query_manager(query_manager: Arc<QueryManager>, mode: ExecutionMode) -> Result<Self> {
        let config = SessionConfig::new()
            .with_information_schema(true)
            .with_batch_size(8192)
            .with_target_partitions(num_cpus::get());

        let ctx = Arc::new(SessionContext::new_with_config(config));

        Ok(Self {
            ctx,
            query_manager,
            mode,
        })
    }

    /// Execute a SQL query and return a DfxFrame for further operations
    pub async fn sql(&self, sql: &str) -> Result<DfxFrame> {
        let df = self.ctx.sql(sql).await?;
        Ok(DfxFrame::new(df, self.ctx.clone()))
    }

    /// Read a Parquet file/directory and return a DfxFrame
    pub async fn read_parquet(&self, path: &str) -> Result<DfxFrame> {
        let df = self.ctx.read_parquet(path, ParquetReadOptions::default()).await?;
        Ok(DfxFrame::new(df, self.ctx.clone()))
    }

    /// Read a CSV file and return a DfxFrame
    pub async fn read_csv(&self, path: &str) -> Result<DfxFrame> {
        let df = self.ctx.read_csv(path, CsvReadOptions::default()).await?;
        Ok(DfxFrame::new(df, self.ctx.clone()))
    }

    /// Read a JSON file and return a DfxFrame
    pub async fn read_json(&self, path: &str) -> Result<DfxFrame> {
        let df = self.ctx.read_json(path, NdJsonReadOptions::default()).await?;
        Ok(DfxFrame::new(df, self.ctx.clone()))
    }

    /// Access a registered table and return a DfxFrame
    pub async fn table(&self, name: &str) -> Result<DfxFrame> {
        let df = self.ctx.table(name).await?;
        Ok(DfxFrame::new(df, self.ctx.clone()))
    }

    /// Create an empty DfxFrame for testing
    pub fn read_empty(&self) -> Result<DfxFrame> {
        let df = self.ctx.read_empty()?;
        Ok(DfxFrame::new(df, self.ctx.clone()))
    }

    /// Register a Parquet file as a table
    pub async fn register_parquet(&self, name: &str, path: &str) -> Result<()> {
        self.ctx.register_parquet(name, path, ParquetReadOptions::default()).await?;
        Ok(())
    }

    /// Register a CSV file as a table
    pub async fn register_csv(&self, name: &str, path: &str) -> Result<()> {
        self.ctx.register_csv(name, path, CsvReadOptions::default()).await?;
        Ok(())
    }

    /// Register a JSON file as a table
    pub async fn register_json(&self, name: &str, path: &str) -> Result<()> {
        self.ctx.register_json(name, path, NdJsonReadOptions::default()).await?;
        Ok(())
    }

    /// Get the underlying SessionContext for direct access to DataFusion APIs
    pub fn context(&self) -> &Arc<SessionContext> {
        &self.ctx
    }

    /// List all available tables
    pub fn list_tables(&self) -> Result<Vec<String>> {
        let mut tables = Vec::new();
        for catalog_name in self.ctx.catalog_names() {
            if let Some(catalog) = self.ctx.catalog(&catalog_name) {
                for schema_name in catalog.schema_names() {
                    if let Some(schema) = catalog.schema(&schema_name) {
                        for table in schema.table_names() {
                            tables.push(format!("{}.{}.{}", catalog_name, schema_name, table));
                        }
                    }
                }
            }
        }
        Ok(tables)
    }

    /// Get schema for a table
    pub async fn get_table_schema(&self, table_name: &str) -> Result<arrow::datatypes::SchemaRef> {
        let df = self.ctx.table(table_name).await?;
        Ok(df.schema().clone().into())
    }

    /// Get query manager for external access
    pub fn query_manager(&self) -> &Arc<QueryManager> {
        &self.query_manager
    }

    /// Get the execution mode
    pub fn mode(&self) -> ExecutionMode {
        self.mode
    }

    /// List catalogs
    pub fn list_catalogs(&self) -> Vec<String> {
        self.ctx.catalog_names()
    }

    /// List schemas in a catalog
    pub fn list_schemas(&self, catalog: &str) -> Result<Vec<String>> {
        if let Some(cat) = self.ctx.catalog(catalog) {
            Ok(cat.schema_names())
        } else {
            Err(anyhow::anyhow!("Catalog '{}' not found", catalog))
        }
    }

    /// List tables in a schema
    pub fn list_schema_tables(&self, catalog: &str, schema: &str) -> Result<Vec<String>> {
        if let Some(cat) = self.ctx.catalog(catalog) {
            if let Some(schema) = cat.schema(schema) {
                Ok(schema.table_names())
            } else {
                Err(anyhow::anyhow!("Schema '{}.{}' not found", catalog, schema))
            }
        } else {
            Err(anyhow::anyhow!("Catalog '{}' not found", catalog))
        }
    }

    // ========================================================================
    // UDF Registration Methods
    // ========================================================================

    /// Register a scalar UDF (User-Defined Function)
    pub fn register_udf(&self, udf: ScalarUDF) {
        self.ctx.register_udf(udf);
    }

    /// Register an aggregate UDF (User-Defined Aggregate Function)
    pub fn register_udaf(&self, udaf: AggregateUDF) {
        self.ctx.register_udaf(udaf);
    }

    /// Register a window UDF (User-Defined Window Function)
    pub fn register_udwf(&self, udwf: WindowUDF) {
        self.ctx.register_udwf(udwf);
    }

    /// Deregister a scalar UDF
    pub fn deregister_udf(&self, name: &str) -> Result<()> {
        self.ctx.deregister_udf(name);
        Ok(())
    }

    /// Deregister an aggregate UDF
    pub fn deregister_udaf(&self, name: &str) -> Result<()> {
        self.ctx.deregister_udaf(name);
        Ok(())
    }

    /// Deregister a window UDF
    pub fn deregister_udwf(&self, name: &str) -> Result<()> {
        self.ctx.deregister_udwf(name);
        Ok(())
    }

    /// Create and register a simple scalar UDF from a closure
    pub fn create_scalar_udf(
        &self,
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        func: impl Fn(&[ArrayRef]) -> Result<ArrayRef> + Send + Sync + 'static,
    ) -> ScalarUDF {
        let udf = builders::create_scalar_udf(name, input_types, return_type, func);
        self.register_udf(udf.clone());
        udf
    }

    /// Create and register a scalar UDF with custom volatility
    pub fn create_scalar_udf_with_volatility(
        &self,
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        volatility: Volatility,
        func: impl Fn(&[ArrayRef]) -> Result<ArrayRef> + Send + Sync + 'static,
    ) -> ScalarUDF {
        let udf = builders::create_scalar_udf_with_volatility(
            name,
            input_types,
            return_type,
            volatility,
            func,
        );
        self.register_udf(udf.clone());
        udf
    }

    /// Create and register an aggregate UDF
    pub fn create_aggregate_udf(
        &self,
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        accumulator: impl Fn() -> Box<dyn Accumulator> + Send + Sync + 'static,
    ) -> AggregateUDF {
        let udaf = builders::create_aggregate_udf(name, input_types, return_type, accumulator);
        self.register_udaf(udaf.clone());
        udaf
    }

    /// Create and register a window UDF
    pub fn create_window_udf(
        &self,
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        partition_evaluator: impl Fn() -> Box<dyn PartitionEvaluator> + Send + Sync + 'static,
    ) -> WindowUDF {
        let udwf = builders::create_window_udf(
            name,
            input_types,
            return_type,
            partition_evaluator,
        );
        self.register_udwf(udwf.clone());
        udwf
    }

    /// List all registered scalar UDFs
    pub fn list_udfs(&self) -> Vec<String> {
        // This would need to be implemented by accessing internal state
        // For now, return empty as DataFusion doesn't expose a list method
        vec![]
    }

    /// List all registered aggregate UDFs
    pub fn list_udafs(&self) -> Vec<String> {
        // This would need to be implemented by accessing internal state
        vec![]
    }

    /// List all registered window UDFs
    pub fn list_udwfs(&self) -> Vec<String> {
        // This would need to be implemented by accessing internal state
        vec![]
    }
}

impl Default for DfxEngine {
    fn default() -> Self {
        Self::new().expect("Failed to create DfxEngine")
    }
}