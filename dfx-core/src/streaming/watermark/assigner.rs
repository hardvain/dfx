use std::any::Any;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan,
    PlanProperties, RecordBatchStream, SendableRecordBatchStream,
};
use datafusion::physical_expr::EquivalenceProperties;
use futures::{Stream, StreamExt};
use tokio::time::{interval, Interval};

use super::{
    Watermark, WatermarkConfig, WatermarkContext, WatermarkGenerator,
    attach_watermark, extract_watermark,
};
use super::generator::WatermarkGeneratorFactory;
use super::generator::{ColumnTimestampExtractor, TimestampExtractor};

/// Physical execution plan that assigns watermarks to a stream
#[derive(Debug)]
pub struct WatermarkAssignerExec {
    /// Input execution plan
    input: Arc<dyn ExecutionPlan>,
    
    /// Watermark configuration
    config: WatermarkConfig,
    
    /// Cached plan properties
    properties: PlanProperties,
}

impl WatermarkAssignerExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, config: WatermarkConfig) -> Self {
        let schema = input.schema();
        
        // Properties remain same as input (watermark doesn't change data properties)
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            input.properties().output_partitioning().clone(),
            input.properties().emission_type,
            input.properties().boundedness,
        );
        
        Self {
            input,
            config,
            properties,
        }
    }
}

impl DisplayAs for WatermarkAssignerExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "WatermarkAssignerExec: column={}, strategy={:?}",
            self.config.timestamp_column, self.config.strategy
        )
    }
}

impl ExecutionPlan for WatermarkAssignerExec {
    fn name(&self) -> &str {
        "WatermarkAssignerExec"
    }
    
    fn as_any(&self) -> &dyn Any {
        self
    }
    
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
    
    fn properties(&self) -> &PlanProperties {
        &self.properties
    }
    
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Plan(
                "WatermarkAssignerExec requires exactly one child".to_string(),
            ));
        }
        
        Ok(Arc::new(WatermarkAssignerExec::new(
            children[0].clone(),
            self.config.clone(),
        )))
    }
    
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let input_stream = self.input.execute(partition, context)?;
        
        // Create watermark generator based on strategy
        let generator = WatermarkGeneratorFactory::create(&self.config.strategy);
        
        // Create timestamp extractor
        let extractor = Box::new(ColumnTimestampExtractor::new(
            self.config.timestamp_column.clone(),
        ));
        
        Ok(Box::pin(WatermarkAssigningStream::new(
            input_stream,
            generator,
            extractor,
            self.config.clone(),
            self.schema(),
        )))
    }
}

/// Stream that assigns watermarks to batches
struct WatermarkAssigningStream {
    /// Input stream
    input: SendableRecordBatchStream,
    
    /// Watermark generator (if any)
    generator: Option<Box<dyn WatermarkGenerator>>,
    
    /// Timestamp extractor
    extractor: Box<dyn TimestampExtractor>,
    
    /// Watermark configuration
    config: WatermarkConfig,
    
    /// Watermark context for tracking
    context: Arc<Mutex<WatermarkContext>>,
    
    /// Schema
    schema: SchemaRef,
    
    /// Periodic interval for watermark emission
    periodic_interval: Option<Interval>,
    
    /// Whether we've emitted the final watermark
    final_watermark_emitted: bool,
}

impl WatermarkAssigningStream {
    fn new(
        input: SendableRecordBatchStream,
        generator: Option<Box<dyn WatermarkGenerator>>,
        extractor: Box<dyn TimestampExtractor>,
        config: WatermarkConfig,
        schema: SchemaRef,
    ) -> Self {
        // Set up periodic interval if needed
        let periodic_interval = config.periodic_interval.map(|duration| {
            let mut interval = interval(duration);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval
        });
        
        Self {
            input,
            generator,
            extractor,
            config,
            context: Arc::new(Mutex::new(WatermarkContext::default())),
            schema,
            periodic_interval,
            final_watermark_emitted: false,
        }
    }
    
    /// Process a batch and potentially generate watermarks
    fn process_batch(&mut self, batch: RecordBatch) -> Option<RecordBatch> {
        // Extract timestamps from the batch
        let timestamps = self.extractor.extract_timestamps(&batch);
        
        // Get current context
        let mut context = self.context.lock().unwrap();
        
        // Track late events
        let mut _late_count = 0;
        let mut valid_timestamps = Vec::new();
        
        for timestamp_opt in timestamps {
            if let Some(timestamp) = timestamp_opt {
                context.observe_event(timestamp);
                
                // Check if event is late
                if context.is_late(timestamp, self.config.allowed_lateness) {
                    _late_count += 1;
                    match self.config.late_data_handling {
                        super::LateDataHandling::Drop => {
                            context.record_late_event();
                            // Skip this event
                            continue;
                        }
                        super::LateDataHandling::SideOutput => {
                            // TODO: Send to side output
                            context.record_late_event();
                        }
                        super::LateDataHandling::Recompute => {
                            // Include late data
                            valid_timestamps.push(timestamp);
                        }
                    }
                } else {
                    valid_timestamps.push(timestamp);
                }
            }
        }
        
        // Generate watermark based on observed timestamps
        let mut new_watermark = None;
        if let Some(ref mut gen) = self.generator {
            for timestamp in valid_timestamps {
                if let Some(wm) = gen.on_event(timestamp, context.current_watermark.timestamp()) {
                    new_watermark = Some(wm);
                }
            }
        }
        
        // Update context with new watermark
        if let Some(wm) = new_watermark {
            context.update_watermark(wm);
        }
        
        drop(context); // Release lock
        
        // Attach watermark to batch if we have one
        if let Some(wm) = new_watermark {
            Some(attach_watermark(batch, wm))
        } else {
            // Check if batch already has a watermark
            if extract_watermark(&batch).is_some() {
                Some(batch)
            } else {
                // No watermark to attach
                Some(batch)
            }
        }
    }
    
    /// Check for periodic watermark emission
    fn check_periodic_watermark(&mut self) -> Option<RecordBatch> {
        if let Some(ref mut gen) = self.generator {
            let current_time = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;
            
            if let Some(wm) = gen.on_periodic_emit(current_time) {
                let mut context = self.context.lock().unwrap();
                if context.update_watermark(wm) {
                    // Create an empty batch with just the watermark
                    // This is a watermark-only message
                    let empty_batch = RecordBatch::new_empty(self.schema.clone());
                    return Some(attach_watermark(empty_batch, wm));
                }
            }
        }
        None
    }
}

impl Stream for WatermarkAssigningStream {
    type Item = DFResult<RecordBatch>;
    
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Check for periodic watermark emission
        if let Some(ref mut interval) = self.periodic_interval {
            if interval.poll_tick(cx).is_ready() {
                if let Some(watermark_batch) = self.check_periodic_watermark() {
                    return Poll::Ready(Some(Ok(watermark_batch)));
                }
            }
        }
        
        // Poll input stream
        match self.input.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                // Process the batch
                if let Some(processed) = self.process_batch(batch) {
                    Poll::Ready(Some(Ok(processed)))
                } else {
                    // Batch was dropped (e.g., all late data)
                    // Poll again
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => {
                // Stream ended, emit final watermark once
                if !self.final_watermark_emitted && self.generator.is_some() {
                    self.final_watermark_emitted = true;
                    let mut context = self.context.lock().unwrap();
                    context.update_watermark(Watermark::MaxWatermark);
                    
                    // Create final batch with max watermark
                    let empty_batch = RecordBatch::new_empty(self.schema.clone());
                    let final_batch = attach_watermark(empty_batch, Watermark::MaxWatermark);
                    
                    Poll::Ready(Some(Ok(final_batch)))
                } else {
                    Poll::Ready(None)
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RecordBatchStream for WatermarkAssigningStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streaming::{MockStreamProvider, MockStreamConfig, WatermarkStrategy};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::datasource::TableProvider;
    use datafusion::execution::context::SessionContext;
    use std::time::Duration;
    use tokio_stream::StreamExt;
    
    #[tokio::test]
    async fn test_watermark_assigner() -> Result<(), Box<dyn std::error::Error>> {
        // Create mock source with timestamps
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("timestamp", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("value", DataType::Float64, false),
        ]));
        
        let config = MockStreamConfig {
            schema: schema.clone(),
            batch_size: 10,
            generation_interval: None,
            seed: Some(42),
            max_batches: Some(3), // Bounded for testing
            include_watermark: false, // We'll add our own
            ..Default::default()
        };
        
        let provider = MockStreamProvider::new(config);
        let ctx = SessionContext::new();
        
        // Get execution plan
        let exec = provider.scan(&ctx.state(), None, &[], None).await?;
        
        // Create watermark assigner
        let watermark_config = WatermarkConfig {
            timestamp_column: "timestamp".to_string(),
            strategy: WatermarkStrategy::BoundedOutOfOrderness {
                max_delay: Duration::from_millis(1000),
            },
            periodic_interval: None,
            allowed_lateness: Duration::from_secs(5),
            late_data_handling: super::super::LateDataHandling::Drop,
        };
        
        let watermark_exec = Arc::new(WatermarkAssignerExec::new(exec, watermark_config));
        
        // Execute and collect results
        let mut stream = watermark_exec.execute(0, ctx.task_ctx())?;
        
        let mut watermarks_seen = Vec::new();
        let mut batch_count = 0;
        
        while let Some(result) = stream.next().await {
            let batch = result?;
            batch_count += 1;
            
            // Check for watermark
            if let Some(wm) = extract_watermark(&batch) {
                watermarks_seen.push(wm);
            }
        }
        
        // Should have processed batches
        assert!(batch_count > 0, "Should have processed some batches");
        
        // Should have generated watermarks
        assert!(!watermarks_seen.is_empty(), "Should have generated watermarks");
        
        // Watermarks should be monotonically increasing
        for i in 1..watermarks_seen.len() {
            assert!(
                watermarks_seen[i] >= watermarks_seen[i - 1],
                "Watermarks should be monotonically increasing"
            );
        }
        
        Ok(())
    }
}