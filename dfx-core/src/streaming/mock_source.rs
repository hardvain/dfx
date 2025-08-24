use std::any::Any;
use std::sync::Arc;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use anyhow::Result;
use arrow::array::{
    ArrayRef, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, 
    StringArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan,
    Partitioning, PlanProperties, RecordBatchStream, SendableRecordBatchStream,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_expr::EquivalenceProperties;
use futures::Stream;
use rand::{thread_rng, Rng};
use tokio::time::{interval, Interval, MissedTickBehavior};

use crate::streaming::table_provider::StreamingTableProvider;

/// Configuration for the mock stream source
#[derive(Debug, Clone)]
pub struct MockStreamConfig {
    /// Schema of the generated data
    pub schema: SchemaRef,
    /// Number of rows per batch
    pub batch_size: usize,
    /// Interval between batch generation (None for continuous)
    pub generation_interval: Option<Duration>,
    /// Optional seed for deterministic data generation
    pub seed: Option<u64>,
    /// Maximum number of batches to generate (None for infinite)
    pub max_batches: Option<usize>,
    /// Whether to include watermark in metadata
    pub include_watermark: bool,
    /// Watermark delay (how far behind current time)
    pub watermark_delay: Duration,
}

impl Default for MockStreamConfig {
    fn default() -> Self {
        Self {
            schema: Arc::new(Schema::empty()),
            batch_size: 1000,
            generation_interval: Some(Duration::from_millis(100)),
            seed: None,
            max_batches: None,
            include_watermark: true,
            watermark_delay: Duration::from_secs(5),
        }
    }
}

/// Mock streaming table provider for testing
#[derive(Debug)]
pub struct MockStreamProvider {
    config: MockStreamConfig,
}

impl MockStreamProvider {
    pub fn new(config: MockStreamConfig) -> Self {
        // Register this as a streaming provider
        use crate::streaming::table_provider::register_streaming_provider;
        register_streaming_provider("mock_stream");
        
        Self { config }
    }

    /// Create a simple mock source with common fields
    pub fn create_simple(batch_size: usize, interval_ms: u64) -> Self {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("timestamp", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("value", DataType::Float64, false),
            Field::new("category", DataType::Utf8, false),
            Field::new("active", DataType::Boolean, false),
        ]));

        let config = MockStreamConfig {
            schema,
            batch_size,
            generation_interval: Some(Duration::from_millis(interval_ms)),
            ..Default::default()
        };

        Self::new(config)
    }
}

#[async_trait]
impl TableProvider for MockStreamProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.config.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let projected_schema = match projection {
            Some(indices) => {
                let fields: Vec<Field> = indices
                    .iter()
                    .map(|i| self.config.schema.field(*i).clone())
                    .collect();
                Arc::new(Schema::new(fields))
            }
            None => self.config.schema.clone(),
        };

        Ok(Arc::new(MockStreamExec::new(
            self.config.clone(),
            projected_schema,
            projection.cloned(),
        )))
    }
}

/// Mark MockStreamProvider as a streaming source
impl StreamingTableProvider for MockStreamProvider {
    fn is_streaming(&self) -> bool {
        true
    }
    
    fn watermark_column(&self) -> Option<&str> {
        if self.config.include_watermark {
            Some("_watermark")
        } else {
            None
        }
    }
    
    fn event_time_column(&self) -> Option<&str> {
        // Find the first timestamp column in the schema
        self.config.schema.fields()
            .iter()
            .find(|f| matches!(f.data_type(), DataType::Timestamp(_, _)))
            .map(|f| f.name().as_str())
    }
    
    fn idle_time(&self) -> Option<Duration> {
        // Use generation interval as idle time
        self.config.generation_interval
    }
}

/// Execution plan for mock streaming source
#[derive(Debug)]
struct MockStreamExec {
    config: MockStreamConfig,
    projected_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    properties: PlanProperties,
}

impl MockStreamExec {
    fn new(
        config: MockStreamConfig,
        projected_schema: SchemaRef,
        projection: Option<Vec<usize>>,
    ) -> Self {
        // If max_batches is set, the stream is bounded
        let boundedness = if config.max_batches.is_some() {
            Boundedness::Bounded
        } else {
            Boundedness::Unbounded { requires_infinite_memory: false }
        };
        
        let properties = PlanProperties::new(
            EquivalenceProperties::new(projected_schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            boundedness,
        );

        Self {
            config,
            projected_schema,
            projection,
            properties,
        }
    }
}

impl DisplayAs for MockStreamExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "MockStreamExec: batch_size={}, interval={:?}",
            self.config.batch_size,
            self.config.generation_interval
        )
    }
}

impl ExecutionPlan for MockStreamExec {
    fn name(&self) -> &str {
        "MockStreamExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.projected_schema.clone()
    }

    fn properties(&self) -> &PlanProperties {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<datafusion::execution::TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        Ok(Box::pin(MockStream::new(
            self.config.clone(),
            self.projected_schema.clone(),
            self.projection.clone(),
        )))
    }
}

/// Stream implementation that generates random data
struct MockStream {
    config: MockStreamConfig,
    schema: SchemaRef,
    projection: Option<Vec<usize>>,
    interval: Option<Interval>,
    batch_count: usize,
    row_counter: i64,
    start_time: Instant,
}

impl MockStream {
    fn new(config: MockStreamConfig, schema: SchemaRef, projection: Option<Vec<usize>>) -> Self {
        let interval = config.generation_interval.map(|duration| {
            let mut interval = interval(duration);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            interval
        });

        Self {
            config,
            schema,
            projection,
            interval,
            batch_count: 0,
            row_counter: 0,
            start_time: Instant::now(),
        }
    }

    fn generate_batch(&mut self) -> Result<RecordBatch> {
        let mut arrays: Vec<ArrayRef> = Vec::new();
        let batch_size = self.config.batch_size;

        // Generate data for each field in the original schema
        let schema = self.config.schema.clone();
        for field in schema.fields() {
            let array = self.generate_array(field, batch_size)?;
            arrays.push(array);
        }

        // Apply projection if needed
        let (final_arrays, final_schema) = match &self.projection {
            Some(indices) => {
                let projected_arrays: Vec<ArrayRef> = indices
                    .iter()
                    .map(|&i| arrays[i].clone())
                    .collect();
                (projected_arrays, self.schema.clone())
            }
            None => (arrays, self.config.schema.clone()),
        };

        // Create the record batch
        let mut batch = RecordBatch::try_new(final_schema, final_arrays)
            .map_err(|e| anyhow::anyhow!("Failed to create record batch: {}", e))?;

        // Add metadata if watermark is enabled
        if self.config.include_watermark {
            let current_time = Instant::now();
            let elapsed = current_time.duration_since(self.start_time);
            let watermark = elapsed.saturating_sub(self.config.watermark_delay).as_millis() as i64;

            let metadata = std::collections::HashMap::from([
                ("watermark".to_string(), watermark.to_string()),
                ("batch_id".to_string(), self.batch_count.to_string()),
            ]);

            // Create new schema with metadata
            let schema_with_metadata = Schema::new_with_metadata(
                batch.schema().fields().to_vec(),
                metadata,
            );

            batch = RecordBatch::try_new(
                Arc::new(schema_with_metadata),
                batch.columns().to_vec(),
            )
            .map_err(|e| anyhow::anyhow!("Failed to add metadata: {}", e))?;
        }

        self.batch_count += 1;
        self.row_counter += batch_size as i64;

        Ok(batch)
    }

    fn generate_array(&self, field: &Field, size: usize) -> Result<ArrayRef> {
        let mut rng = thread_rng();

        let array: ArrayRef = match field.data_type() {
            DataType::Boolean => {
                let values: Vec<bool> = (0..size).map(|_| rng.gen_bool(0.5)).collect();
                Arc::new(BooleanArray::from(values))
            }
            DataType::Int32 => {
                let values: Vec<i32> = (0..size).map(|_| rng.gen_range(0..1000)).collect();
                Arc::new(Int32Array::from(values))
            }
            DataType::Int64 => {
                // Special handling for 'id' field to generate sequential IDs
                if field.name() == "id" {
                    let start = self.row_counter;
                    let values: Vec<i64> = (0..size as i64).map(|i| start + i).collect();
                    Arc::new(Int64Array::from(values))
                } else {
                    let values: Vec<i64> = (0..size).map(|_| rng.gen_range(0..10000)).collect();
                    Arc::new(Int64Array::from(values))
                }
            }
            DataType::UInt32 => {
                let values: Vec<u32> = (0..size).map(|_| rng.gen_range(0..1000)).collect();
                Arc::new(UInt32Array::from(values))
            }
            DataType::UInt64 => {
                let values: Vec<u64> = (0..size).map(|_| rng.gen_range(0..10000)).collect();
                Arc::new(UInt64Array::from(values))
            }
            DataType::Float32 => {
                let values: Vec<f32> = (0..size).map(|_| rng.gen_range(0.0..100.0)).collect();
                Arc::new(Float32Array::from(values))
            }
            DataType::Float64 => {
                let values: Vec<f64> = (0..size).map(|_| rng.gen_range(0.0..1000.0)).collect();
                Arc::new(Float64Array::from(values))
            }
            DataType::Utf8 => {
                // Generate category-like strings
                let categories = ["A", "B", "C", "D", "E"];
                let values: Vec<&str> = (0..size)
                    .map(|_| categories[rng.gen_range(0..categories.len())])
                    .collect();
                Arc::new(StringArray::from(values))
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                // Generate timestamps around current time
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_micros() as i64;
                
                let values: Vec<i64> = (0..size)
                    .map(|_| now + rng.gen_range(-1000000..1000000))
                    .collect();
                Arc::new(TimestampMicrosecondArray::from(values))
            }
            dt => {
                return Err(anyhow::anyhow!("Unsupported data type for mock source: {:?}", dt));
            }
        };

        Ok(array)
    }
}

impl Stream for MockStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Check if we've reached max batches
        if let Some(max) = self.config.max_batches {
            if self.batch_count >= max {
                return Poll::Ready(None);
            }
        }

        // If we have an interval, wait for it
        if let Some(ref mut interval) = self.interval {
            match interval.poll_tick(cx) {
                Poll::Ready(_) => {
                    // Time to generate a new batch
                    match self.generate_batch() {
                        Ok(batch) => Poll::Ready(Some(Ok(batch))),
                        Err(e) => Poll::Ready(Some(Err(DataFusionError::Execution(e.to_string())))),
                    }
                }
                Poll::Pending => Poll::Pending,
            }
        } else {
            // No interval, generate continuously
            match self.generate_batch() {
                Ok(batch) => Poll::Ready(Some(Ok(batch))),
                Err(e) => Poll::Ready(Some(Err(DataFusionError::Execution(e.to_string())))),
            }
        }
    }
}

impl RecordBatchStream for MockStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::context::SessionContext;
    use tokio_stream::StreamExt;

    #[tokio::test]
    async fn test_mock_stream_provider() -> Result<()> {
        // Create a mock source
        let provider = MockStreamProvider::create_simple(100, 10);
        
        // Create session and register the table
        let ctx = SessionContext::new();
        ctx.register_table("mock_stream", Arc::new(provider))?;

        // Query the table
        let df = ctx.sql("SELECT * FROM mock_stream LIMIT 500").await?;
        let batches = df.collect().await.unwrap();
        
        // Verify we got data
        assert!(!batches.is_empty());
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 500);

        Ok(())
    }

    #[tokio::test]
    async fn test_infinite_stream() -> Result<()> {
        let config = MockStreamConfig {
            schema: Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", DataType::Float64, false),
            ])),
            batch_size: 10,
            generation_interval: Some(Duration::from_millis(1)),
            max_batches: Some(5), // Limit for testing
            ..Default::default()
        };

        let provider = MockStreamProvider::new(config);
        let ctx = SessionContext::new();
        let exec = provider
            .scan(&ctx.state(), None, &[], None)
            .await?;

        let stream = exec.execute(0, ctx.task_ctx())?;
        let mut stream = Box::pin(stream);

        let mut batch_count = 0;
        while let Some(result) = stream.next().await {
            let batch = result?;
            assert_eq!(batch.num_rows(), 10);
            batch_count += 1;
        }

        assert_eq!(batch_count, 5);
        Ok(())
    }

    #[tokio::test]
    async fn test_projection() -> Result<()> {
        let config = MockStreamConfig {
            schema: Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Float64, false),
                Field::new("c", DataType::Utf8, false),
            ])),
            batch_size: 50,
            generation_interval: None,
            max_batches: Some(1),
            ..Default::default()
        };

        let provider = MockStreamProvider::new(config);
        let ctx = SessionContext::new();
        
        // Scan with projection
        let projection = vec![0, 2]; // Select columns 'a' and 'c'
        let exec = provider
            .scan(&ctx.state(), Some(&projection), &[], None)
            .await?;

        let stream = exec.execute(0, ctx.task_ctx())?;
        let mut stream = Box::pin(stream);

        if let Some(result) = stream.next().await {
            let batch = result?;
            assert_eq!(batch.num_columns(), 2);
            assert_eq!(batch.schema().field(0).name(), "a");
            assert_eq!(batch.schema().field(1).name(), "c");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_watermark_metadata() -> Result<()> {
        let config = MockStreamConfig {
            schema: Arc::new(Schema::new(vec![
                Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), false),
                Field::new("value", DataType::Int64, false),
            ])),
            batch_size: 100,
            generation_interval: Some(Duration::from_millis(10)),
            max_batches: Some(2),
            include_watermark: true,
            watermark_delay: Duration::from_millis(100),
            ..Default::default()
        };

        let provider = MockStreamProvider::new(config);
        let ctx = SessionContext::new();
        let exec = provider
            .scan(&ctx.state(), None, &[], None)
            .await?;

        let stream = exec.execute(0, ctx.task_ctx())?;
        let mut stream = Box::pin(stream);

        let mut batch_id = 0;
        while let Some(result) = stream.next().await {
            let batch = result?;
            
            // Check metadata
            let schema = batch.schema();
            let metadata = schema.metadata();
            assert!(metadata.contains_key("watermark"));
            assert!(metadata.contains_key("batch_id"));
            assert_eq!(metadata.get("batch_id").unwrap(), &batch_id.to_string());
            
            batch_id += 1;
        }

        Ok(())
    }
}