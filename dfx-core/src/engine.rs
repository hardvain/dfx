use crate::types::{
    ColumnInfo, ExecuteOptions, OutputFormat, QueryMetadata, QueryOutput, QueryResponse,
    QueryStats, QueryState, SchemaInfo,
};
use crate::query_manager::QueryManager;
use anyhow::Result;
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::prelude::*;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

/// Main DFX execution engine
pub struct DfxEngine {
    ctx: SessionContext,
    query_manager: Arc<QueryManager>,
}

impl DfxEngine {
    /// Create a new DFX engine instance
    pub fn new() -> Result<Self> {
        let config = SessionConfig::new()
            .with_information_schema(true)
            .with_batch_size(8192)
            .with_target_partitions(num_cpus::get());

        let ctx = SessionContext::new_with_config(config);
        let query_manager = Arc::new(QueryManager::new());

        Ok(Self { ctx, query_manager })
    }

    /// Create engine with custom query manager
    pub fn with_query_manager(query_manager: Arc<QueryManager>) -> Result<Self> {
        let config = SessionConfig::new()
            .with_information_schema(true)
            .with_batch_size(8192)
            .with_target_partitions(num_cpus::get());

        let ctx = SessionContext::new_with_config(config);

        Ok(Self { ctx, query_manager })
    }

    /// Execute SQL with specified options
    pub async fn execute_sql(
        &self,
        sql: &str,
        options: ExecuteOptions,
    ) -> Result<QueryOutput> {
        let planning_start = Instant::now();

        // Register query with manager
        let query_id = self
            .query_manager
            .register_query(sql.to_string(), None, None)?;

        // Update state to planning
        self.query_manager
            .update_state(query_id, QueryState::Planning)?;

        // Parse and plan
        let df = match self.ctx.sql(sql).await {
            Ok(df) => df,
            Err(e) => {
                self.query_manager
                    .mark_failed(query_id, e.to_string())?;
                return Err(e.into());
            }
        };

        let planning_time_ms = planning_start.elapsed().as_millis() as u64;

        // Get schema
        let schema = df.schema().clone().into();

        // Estimate result size
        let estimated_size = self.estimate_result_size(&df).await.unwrap_or(0);

        // Determine output format
        let output_format = options.preferred_format.unwrap_or_else(|| {
            if estimated_size > options.streaming_threshold {
                OutputFormat::Streaming
            } else {
                OutputFormat::Arrow
            }
        });

        // Update state to running
        self.query_manager
            .update_state(query_id, QueryState::Running)?;

        let execution_start = Instant::now();

        let result = match output_format {
            OutputFormat::Streaming => {
                // Return streaming results for large queries
                match df.execute_stream().await {
                    Ok(stream) => {
                        let stats = QueryStats {
                            query_id: query_id.to_string(),
                            rows_produced: None,
                            bytes_scanned: Some(estimated_size),
                            execution_time_ms: 0, // Will be updated as stream is consumed
                            planning_time_ms,
                        };

                        self.query_manager.update_stats(query_id, stats.clone())?;

                        Ok(QueryOutput::Stream {
                            schema,
                            stream,
                            stats,
                        })
                    }
                    Err(e) => {
                        self.query_manager
                            .mark_failed(query_id, e.to_string())?;
                        Err(e.into())
                    }
                }
            }
            OutputFormat::Arrow => {
                // Collect results for small queries
                match df.collect().await {
                    Ok(batches) => {
                        let rows_produced = batches.iter().map(|b| b.num_rows()).sum();
                        let execution_time_ms = execution_start.elapsed().as_millis() as u64;

                        let stats = QueryStats {
                            query_id: query_id.to_string(),
                            rows_produced: Some(rows_produced),
                            bytes_scanned: Some(estimated_size),
                            execution_time_ms,
                            planning_time_ms,
                        };

                        self.query_manager.update_stats(query_id, stats.clone())?;
                        self.query_manager
                            .update_state(query_id, QueryState::Completed)?;

                        Ok(QueryOutput::Batches {
                            schema,
                            batches,
                            stats,
                        })
                    }
                    Err(e) => {
                        self.query_manager
                            .mark_failed(query_id, e.to_string())?;
                        Err(e.into())
                    }
                }
            }
            OutputFormat::Json => {
                // Convert to JSON for REST APIs
                match df.collect().await {
                    Ok(batches) => {
                        let execution_time_ms = execution_start.elapsed().as_millis() as u64;

                        let response = self.batches_to_json_response(
                            query_id,
                            batches,
                            schema,
                            execution_time_ms,
                        )?;

                        self.query_manager
                            .update_state(query_id, QueryState::Completed)?;

                        Ok(QueryOutput::Json { response })
                    }
                    Err(e) => {
                        self.query_manager
                            .mark_failed(query_id, e.to_string())?;
                        Err(e.into())
                    }
                }
            }
        };

        result
    }

    /// Get the underlying SessionContext for direct access to DataFusion APIs
    pub fn context(&self) -> &SessionContext {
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
    pub async fn get_table_schema(&self, table_name: &str) -> Result<SchemaRef> {
        let df = self.ctx.table(table_name).await?;
        Ok(df.schema().clone().into())
    }

    /// Get query manager for external access
    pub fn query_manager(&self) -> &Arc<QueryManager> {
        &self.query_manager
    }

    /// Cancel a running query
    pub fn cancel_query(&self, query_id: Uuid) -> Result<()> {
        self.query_manager.cancel_query(query_id)
    }

    /// Get query status
    pub fn get_query_status(&self, query_id: Uuid) -> Option<QueryState> {
        self.query_manager.get_query_status(query_id)
    }

    /// List recent queries
    pub fn list_recent_queries(&self, limit: usize) -> Vec<crate::types::QuerySummary> {
        self.query_manager.get_recent_queries(limit)
    }

    /// Estimate result size for a DataFrame
    async fn estimate_result_size(&self, df: &DataFrame) -> Result<usize> {
        // Simple estimation based on schema and potential row count
        // In production, this would use statistics from the table
        let schema = df.schema();
        let avg_row_size = schema
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                arrow::datatypes::DataType::Int32 => 4,
                arrow::datatypes::DataType::Int64 => 8,
                arrow::datatypes::DataType::Float32 => 4,
                arrow::datatypes::DataType::Float64 => 8,
                arrow::datatypes::DataType::Utf8 => 20, // Estimate
                _ => 8,
            })
            .sum::<usize>();

        // Rough estimate - in production would use table statistics
        Ok(avg_row_size * 1000000) // Assume 1M rows for now
    }

    /// Convert RecordBatches to JSON response
    fn batches_to_json_response(
        &self,
        query_id: Uuid,
        batches: Vec<RecordBatch>,
        schema: SchemaRef,
        execution_time_ms: u64,
    ) -> Result<QueryResponse> {
        let mut data = Vec::new();
        let mut total_rows = 0;

        for batch in &batches {
            total_rows += batch.num_rows();

            // Convert each row to JSON
            for row_idx in 0..batch.num_rows() {
                let mut row_obj = serde_json::Map::new();

                for (col_idx, field) in schema.fields().iter().enumerate() {
                    let column = batch.column(col_idx);
                    let value = arrow_value_to_json(column, row_idx)?;
                    row_obj.insert(field.name().clone(), value);
                }

                data.push(serde_json::Value::Object(row_obj));
            }
        }

        let schema_info = SchemaInfo {
            columns: schema
                .fields()
                .iter()
                .map(|f| ColumnInfo {
                    name: f.name().clone(),
                    data_type: format!("{:?}", f.data_type()),
                    nullable: f.is_nullable(),
                })
                .collect(),
        };

        Ok(QueryResponse {
            metadata: QueryMetadata {
                query_id: query_id.to_string(),
                status: "success".to_string(),
                rows_returned: total_rows,
                execution_time_ms,
                warnings: vec![],
            },
            schema: schema_info,
            data,
        })
    }
}

impl Default for DfxEngine {
    fn default() -> Self {
        Self::new().expect("Failed to create DfxEngine")
    }
}

/// Convert Arrow array value to JSON
fn arrow_value_to_json(
    array: &dyn arrow::array::Array,
    row: usize,
) -> Result<serde_json::Value> {
    use arrow::array::*;

    if array.is_null(row) {
        return Ok(serde_json::Value::Null);
    }

    // Handle different array types
    if let Some(arr) = array.as_any().downcast_ref::<Int32Array>() {
        Ok(serde_json::Value::Number(arr.value(row).into()))
    } else if let Some(arr) = array.as_any().downcast_ref::<Int64Array>() {
        Ok(serde_json::Value::Number(arr.value(row).into()))
    } else if let Some(arr) = array.as_any().downcast_ref::<Float32Array>() {
        Ok(serde_json::Value::from(arr.value(row) as f64))
    } else if let Some(arr) = array.as_any().downcast_ref::<Float64Array>() {
        Ok(serde_json::Value::from(arr.value(row)))
    } else if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
        Ok(serde_json::Value::String(arr.value(row).to_string()))
    } else if let Some(arr) = array.as_any().downcast_ref::<BooleanArray>() {
        Ok(serde_json::Value::Bool(arr.value(row)))
    } else {
        // Fallback to string representation
        Ok(serde_json::Value::String(format!("{:?}", array)))
    }
}