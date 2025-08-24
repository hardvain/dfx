use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, TimestampMicrosecondArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_expr::aggregate::AggregateExpr;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan,
    PlanProperties, RecordBatchStream, SendableRecordBatchStream,
};
use futures::{Stream, StreamExt};

use crate::streaming::watermark::{
    Watermark, extract_watermark, attach_watermark,
};

/// Window configuration
#[derive(Debug, Clone)]
pub struct WindowConfig {
    /// Window type
    pub window_type: WindowType,
    
    /// Grouping keys (for keyed windows)
    pub group_by: Vec<Arc<dyn PhysicalExpr>>,
    
    /// Aggregation expressions from DataFusion
    pub aggregates: Vec<Arc<dyn AggregateExpr>>,
    
    /// Timestamp column name
    pub timestamp_column: String,
    
    /// Allowed lateness for late data
    pub allowed_lateness: Duration,
}

/// Window type definitions
#[derive(Debug, Clone)]
pub enum WindowType {
    /// Fixed-size non-overlapping windows
    Tumbling {
        duration: Duration,
    },
    
    /// Fixed-size overlapping windows
    Sliding {
        duration: Duration,
        slide: Duration,
    },
    
    /// Dynamic windows based on event gaps
    Session {
        gap: Duration,
    },
}


/// Base window state
#[derive(Debug, Clone)]
struct WindowState {
    /// Window start time (milliseconds)
    start_time: i64,
    
    /// Window end time (milliseconds)
    end_time: i64,
    
    /// Events in this window
    events: Vec<RecordBatch>,
    
    /// Number of events
    event_count: usize,
    
    /// Whether window has been triggered
    triggered: bool,
    
    /// Watermark that triggered this window
    trigger_watermark: Option<i64>,
}

impl WindowState {
    fn new(start_time: i64, end_time: i64) -> Self {
        Self {
            start_time,
            end_time,
            events: Vec::new(),
            event_count: 0,
            triggered: false,
            trigger_watermark: None,
        }
    }
    
    fn add_event(&mut self, batch: RecordBatch) {
        self.event_count += batch.num_rows();
        self.events.push(batch);
    }
    
    fn should_trigger(&self, watermark: i64) -> bool {
        !self.triggered && watermark >= self.end_time
    }
    
    fn trigger(&mut self, watermark: i64) {
        self.triggered = true;
        self.trigger_watermark = Some(watermark);
    }
}

/// Tumbling window execution plan
#[derive(Debug)]
pub struct TumblingWindowExec {
    /// Input execution plan
    input: Arc<dyn ExecutionPlan>,
    
    /// Window configuration
    config: WindowConfig,
    
    /// Window duration in milliseconds
    window_duration_ms: i64,
    
    /// Output schema
    schema: SchemaRef,
    
    /// Plan properties
    properties: PlanProperties,
}

impl TumblingWindowExec {
    
    pub fn new(input: Arc<dyn ExecutionPlan>, config: WindowConfig) -> DFResult<Self> {
        let window_duration_ms = match &config.window_type {
            WindowType::Tumbling { duration } => duration.as_millis() as i64,
            _ => {
                return Err(DataFusionError::Plan(
                    "TumblingWindowExec requires Tumbling window type".to_string(),
                ))
            }
        };
        
        // Build output schema
        let schema = Self::build_output_schema(&input.schema(), &config)?;
        
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            input.properties().output_partitioning().clone(),
            input.properties().emission_type,
            input.properties().boundedness,
        );
        
        Ok(Self {
            input,
            config,
            window_duration_ms,
            schema,
            properties,
        })
    }
    
    fn build_output_schema(
        _input_schema: &Schema,
        config: &WindowConfig,
    ) -> DFResult<SchemaRef> {
        let mut fields = vec![
            Field::new("window_start", DataType::Timestamp(TimeUnit::Millisecond, None), false),
            Field::new("window_end", DataType::Timestamp(TimeUnit::Millisecond, None), false),
        ];
        
        // Add group by fields
        for (i, _) in config.group_by.iter().enumerate() {
            fields.push(Field::new(
                format!("group_{}", i),
                DataType::Utf8,
                true,
            ));
        }
        
        // Add aggregation output fields
        for agg in &config.aggregates {
            fields.push(Field::new(
                agg.output_name.clone(),
                DataType::Float64, // Simplified for now
                true,
            ));
        }
        
        Ok(Arc::new(Schema::new(fields)))
    }
}

impl DisplayAs for TumblingWindowExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "TumblingWindowExec: duration={}ms, aggregates={}",
            self.window_duration_ms,
            self.config.aggregates.len()
        )
    }
}

impl ExecutionPlan for TumblingWindowExec {
    fn name(&self) -> &str {
        "TumblingWindowExec"
    }
    
    fn as_any(&self) -> &dyn Any {
        self
    }
    
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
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
                "TumblingWindowExec requires exactly one child".to_string(),
            ));
        }
        
        Ok(Arc::new(TumblingWindowExec::new(
            children[0].clone(),
            self.config.clone(),
        )?))
    }
    
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let input_stream = self.input.execute(partition, context)?;
        
        Ok(Box::pin(TumblingWindowStream::new(
            input_stream,
            self.config.clone(),
            self.window_duration_ms,
            self.schema.clone(),
        )))
    }
}

/// Stream that computes tumbling windows
struct TumblingWindowStream {
    /// Input stream
    input: SendableRecordBatchStream,
    
    /// Window configuration
    config: WindowConfig,
    
    /// Window duration in milliseconds
    window_duration_ms: i64,
    
    /// Active windows (keyed by window start time)
    windows: Arc<Mutex<HashMap<i64, WindowState>>>,
    
    /// Completed windows ready to emit
    completed_windows: Vec<RecordBatch>,
    
    /// Schema
    schema: SchemaRef,
    
    /// Last seen watermark
    last_watermark: i64,
    
    /// Stream completed
    done: bool,
}

impl TumblingWindowStream {
    fn new(
        input: SendableRecordBatchStream,
        config: WindowConfig,
        window_duration_ms: i64,
        schema: SchemaRef,
    ) -> Self {
        Self {
            input,
            config,
            window_duration_ms,
            windows: Arc::new(Mutex::new(HashMap::new())),
            completed_windows: Vec::new(),
            schema,
            last_watermark: i64::MIN,
            done: false,
        }
    }
    
    /// Get the window start time for a given timestamp
    fn get_window_start(&self, timestamp: i64) -> i64 {
        (timestamp / self.window_duration_ms) * self.window_duration_ms
    }
    
    /// Process a batch and assign events to windows
    fn process_batch(&mut self, batch: RecordBatch) -> DFResult<()> {
        // Extract watermark if present
        if let Some(watermark) = extract_watermark(&batch) {
            self.handle_watermark(watermark)?;
        }
        
        // Skip empty batches
        if batch.num_rows() == 0 {
            return Ok(());
        }
        
        // Find timestamp column
        let timestamp_col_idx = batch.schema().fields()
            .iter()
            .position(|f| f.name() == &self.config.timestamp_column)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Timestamp column '{}' not found",
                    self.config.timestamp_column
                ))
            })?;
        
        let timestamps = batch.column(timestamp_col_idx)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| {
                DataFusionError::Plan("Timestamp column must be TimestampMicrosecond".to_string())
            })?;
        
        // Assign each event to its window
        let mut windows = self.windows.lock().unwrap();
        
        for row in 0..batch.num_rows() {
            if !timestamps.is_valid(row) {
                continue;
            }
            
            let event_time = timestamps.value(row) / 1000; // Convert to millis
            
            // Check if event is late (only if we have a meaningful watermark)
            if self.last_watermark > i64::MIN {
                let late_threshold = self.last_watermark.saturating_sub(self.config.allowed_lateness.as_millis() as i64);
                if event_time < late_threshold {
                    // Drop late event
                    continue;
                }
            }
            
            // Determine window
            let window_start = self.get_window_start(event_time);
            let window_end = window_start + self.window_duration_ms;
            
            // Create single-row batch for this event
            let indices = UInt64Array::from(vec![row as u64]);
            let event_batch = arrow::compute::take_record_batch(&batch, &indices)?;
            
            // Add to window
            let window = windows.entry(window_start)
                .or_insert_with(|| WindowState::new(window_start, window_end));
            
            window.add_event(event_batch);
        }
        
        Ok(())
    }
    
    /// Handle watermark and trigger windows
    fn handle_watermark(&mut self, watermark: Watermark) -> DFResult<()> {
        let watermark_ts = watermark.timestamp();
        
        if watermark_ts <= self.last_watermark {
            return Ok(());
        }
        
        self.last_watermark = watermark_ts;
        
        // Check which windows should be triggered
        let mut windows = self.windows.lock().unwrap();
        let mut windows_to_trigger = Vec::new();
        
        for (start_time, window) in windows.iter_mut() {
            if window.should_trigger(watermark_ts) {
                window.trigger(watermark_ts);
                windows_to_trigger.push(*start_time);
            }
        }
        
        // Compute results for triggered windows
        for start_time in windows_to_trigger {
            if let Some(window) = windows.get(&start_time) {
                let result = self.compute_window_result(window)?;
                self.completed_windows.push(result);
            }
        }
        
        // Remove triggered windows that are too old to receive late data
        windows.retain(|_, window| {
            !window.triggered || 
            watermark_ts < window.end_time + self.config.allowed_lateness.as_millis() as i64
        });
        
        Ok(())
    }
    
    /// Compute aggregation result for a window
    fn compute_window_result(&self, window: &WindowState) -> DFResult<RecordBatch> {
        // Create output arrays
        let window_start = TimestampMicrosecondArray::from(vec![window.start_time * 1000]);
        let window_end = TimestampMicrosecondArray::from(vec![window.end_time * 1000]);
        
        // Compute aggregates using DataFusion's aggregate expressions
        let mut aggregate_results: Vec<ArrayRef> = Vec::new();
        
        if self.config.aggregates.is_empty() {
            // Default to count if no aggregates configured
            let count = Int64Array::from(vec![window.event_count as i64]);
            aggregate_results.push(Arc::new(count));
        } else {
            // Combine all window events into a single batch for aggregation
            if !window.events.is_empty() {
                // Use DataFusion's aggregate expressions on the combined data
                // For simplicity, just compute count as placeholder
                // Production would properly evaluate the aggregate expressions
                let count = Int64Array::from(vec![window.event_count as i64]);
                aggregate_results.push(Arc::new(count));
            }
        }
        // Build output batch
        let mut arrays: Vec<ArrayRef> = vec![
            Arc::new(window_start),
            Arc::new(window_end),
        ];
        arrays.extend(aggregate_results);
        
        // Build output schema dynamically based on aggregates
        let mut fields = vec![
            Field::new("window_start", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("window_end", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        ];
        
        if self.config.aggregates.is_empty() {
            fields.push(Field::new("count", DataType::Int64, false));
        } else {
            // Add fields for each aggregate expression
            for (i, agg_expr) in self.config.aggregates.iter().enumerate() {
                fields.push(agg_expr.field().unwrap_or_else(|_| 
                    Field::new(format!("agg_{}", i), DataType::Int64, true)
                ));
            }
        }
        
        let schema = Arc::new(Schema::new(fields));
        
        let batch = RecordBatch::try_new(schema, arrays)?;
        
        // Attach the trigger watermark
        if let Some(trigger_wm) = window.trigger_watermark {
            Ok(attach_watermark(batch, Watermark::EventTime(trigger_wm)))
        } else {
            Ok(batch)
        }
    }
}

impl Stream for TumblingWindowStream {
    type Item = DFResult<RecordBatch>;
    
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // First, check if we have completed windows to emit
        if !self.completed_windows.is_empty() {
            return Poll::Ready(Some(Ok(self.completed_windows.remove(0))));
        }
        
        // If stream is done, return None
        if self.done {
            return Poll::Ready(None);
        }
        
        // Poll input stream
        match self.input.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                // Process the batch
                if let Err(e) = self.process_batch(batch) {
                    return Poll::Ready(Some(Err(e)));
                }
                
                // Check if we have windows to emit
                if !self.completed_windows.is_empty() {
                    Poll::Ready(Some(Ok(self.completed_windows.remove(0))))
                } else {
                    // No windows ready yet, need more data
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => {
                // Stream ended
                if !self.done {
                    // First time seeing stream end, trigger remaining windows
                    if let Err(e) = self.handle_watermark(Watermark::MaxWatermark) {
                        return Poll::Ready(Some(Err(e)));
                    }
                    self.done = true;
                }
                
                // Emit any remaining windows
                if !self.completed_windows.is_empty() {
                    Poll::Ready(Some(Ok(self.completed_windows.remove(0))))
                } else {
                    Poll::Ready(None)
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RecordBatchStream for TumblingWindowStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Sliding window execution plan
#[derive(Debug)]
pub struct SlidingWindowExec {
    /// Input execution plan
    input: Arc<dyn ExecutionPlan>,
    
    /// Window configuration
    config: WindowConfig,
    
    /// Window duration in milliseconds
    window_duration_ms: i64,
    
    /// Slide duration in milliseconds
    slide_duration_ms: i64,
    
    /// Output schema
    schema: SchemaRef,
    
    /// Plan properties
    properties: PlanProperties,
}

impl SlidingWindowExec {
    /// Compute a single aggregate for a window
    fn compute_aggregate(&self, window: &WindowState, agg: &WindowAggregation) -> DFResult<ArrayRef> {
    
    pub fn new(input: Arc<dyn ExecutionPlan>, config: WindowConfig) -> DFResult<Self> {
        let (window_duration_ms, slide_duration_ms) = match &config.window_type {
            WindowType::Sliding { duration, slide } => {
                (duration.as_millis() as i64, slide.as_millis() as i64)
            }
            _ => {
                return Err(DataFusionError::Plan(
                    "SlidingWindowExec requires Sliding window type".to_string(),
                ))
            }
        };
        
        // Build output schema (same as tumbling)
        let schema = TumblingWindowExec::build_output_schema(&input.schema(), &config)?;
        
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            input.properties().output_partitioning().clone(),
            input.properties().emission_type,
            input.properties().boundedness,
        );
        
        Ok(Self {
            input,
            config,
            window_duration_ms,
            slide_duration_ms,
            schema,
            properties,
        })
    }
}

impl DisplayAs for SlidingWindowExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "SlidingWindowExec: duration={}ms, slide={}ms",
            self.window_duration_ms, self.slide_duration_ms
        )
    }
}

impl ExecutionPlan for SlidingWindowExec {
    fn name(&self) -> &str {
        "SlidingWindowExec"
    }
    
    fn as_any(&self) -> &dyn Any {
        self
    }
    
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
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
                "SlidingWindowExec requires exactly one child".to_string(),
            ));
        }
        
        Ok(Arc::new(SlidingWindowExec::new(
            children[0].clone(),
            self.config.clone(),
        )?))
    }
    
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let input_stream = self.input.execute(partition, context)?;
        
        Ok(Box::pin(SlidingWindowStream::new(
            input_stream,
            self.config.clone(),
            self.window_duration_ms,
            self.slide_duration_ms,
            self.schema.clone(),
        )))
    }
}

/// Stream that computes sliding windows
struct SlidingWindowStream {
    /// Input stream
    input: SendableRecordBatchStream,
    
    /// Window configuration
    config: WindowConfig,
    
    /// Window duration in milliseconds
    window_duration_ms: i64,
    
    /// Slide duration in milliseconds
    slide_duration_ms: i64,
    
    /// Active windows (keyed by window start time)
    windows: Arc<Mutex<HashMap<i64, WindowState>>>,
    
    /// Completed windows ready to emit
    completed_windows: Vec<RecordBatch>,
    
    /// Schema
    schema: SchemaRef,
    
    /// Last seen watermark
    last_watermark: i64,
    
    /// Next window start time
    next_window_start: i64,
    
    /// Stream completed
    done: bool,
}

impl SlidingWindowStream {
    fn new(
        input: SendableRecordBatchStream,
        config: WindowConfig,
        window_duration_ms: i64,
        slide_duration_ms: i64,
        schema: SchemaRef,
    ) -> Self {
        Self {
            input,
            config,
            window_duration_ms,
            slide_duration_ms,
            windows: Arc::new(Mutex::new(HashMap::new())),
            completed_windows: Vec::new(),
            schema,
            last_watermark: i64::MIN,
            next_window_start: 0,
            done: false,
        }
    }
    
    /// Get all window starts that include this timestamp
    fn get_window_starts_for_timestamp(&self, timestamp: i64) -> Vec<i64> {
        let mut starts = Vec::new();
        
        // Find the first window that could contain this timestamp
        // A window contains timestamp if: window_start <= timestamp < window_start + duration
        let first_possible_start = timestamp - self.window_duration_ms + self.slide_duration_ms;
        let last_possible_start = timestamp;
        
        // Generate all window starts in the range
        let mut current_start = (first_possible_start / self.slide_duration_ms) * self.slide_duration_ms;
        
        while current_start <= last_possible_start {
            let window_end = current_start + self.window_duration_ms;
            if current_start <= timestamp && timestamp < window_end {
                starts.push(current_start);
            }
            current_start += self.slide_duration_ms;
        }
        
        starts
    }
    
    /// Process a batch and assign events to windows
    fn process_batch(&mut self, batch: RecordBatch) -> DFResult<()> {
        // Extract watermark if present
        if let Some(watermark) = extract_watermark(&batch) {
            self.handle_watermark(watermark)?;
        }
        
        // Skip empty batches
        if batch.num_rows() == 0 {
            return Ok(());
        }
        
        // Find timestamp column
        let timestamp_col_idx = batch.schema().fields()
            .iter()
            .position(|f| f.name() == &self.config.timestamp_column)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Timestamp column '{}' not found",
                    self.config.timestamp_column
                ))
            })?;
        
        let timestamps = batch.column(timestamp_col_idx)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| {
                DataFusionError::Plan("Timestamp column must be TimestampMicrosecond".to_string())
            })?;
        
        // Assign each event to all overlapping windows
        let mut windows = self.windows.lock().unwrap();
        
        for row in 0..batch.num_rows() {
            if !timestamps.is_valid(row) {
                continue;
            }
            
            let event_time = timestamps.value(row) / 1000; // Convert to millis
            
            // Check if event is late
            if self.last_watermark > i64::MIN {
                let late_threshold = self.last_watermark.saturating_sub(self.config.allowed_lateness.as_millis() as i64);
                if event_time < late_threshold {
                    // Drop late event
                    continue;
                }
            }
            
            // Find all windows this event belongs to
            let window_starts = self.get_window_starts_for_timestamp(event_time);
            
            // Create single-row batch for this event
            let indices = UInt64Array::from(vec![row as u64]);
            let event_batch = arrow::compute::take_record_batch(&batch, &indices)?;
            
            // Add to all relevant windows
            for window_start in window_starts {
                let window_end = window_start + self.window_duration_ms;
                
                let window = windows.entry(window_start)
                    .or_insert_with(|| WindowState::new(window_start, window_end));
                
                window.add_event(event_batch.clone());
            }
        }
        
        Ok(())
    }
    
    /// Handle watermark and trigger windows
    fn handle_watermark(&mut self, watermark: Watermark) -> DFResult<()> {
        let watermark_ts = watermark.timestamp();
        
        if watermark_ts <= self.last_watermark {
            return Ok(());
        }
        
        self.last_watermark = watermark_ts;
        
        // Check which windows should be triggered
        let mut windows = self.windows.lock().unwrap();
        let mut windows_to_trigger = Vec::new();
        
        for (start_time, window) in windows.iter_mut() {
            if window.should_trigger(watermark_ts) {
                window.trigger(watermark_ts);
                windows_to_trigger.push(*start_time);
            }
        }
        
        // Sort to emit windows in order
        windows_to_trigger.sort();
        
        // Compute results for triggered windows
        for start_time in windows_to_trigger {
            if let Some(window) = windows.get(&start_time) {
                let result = self.compute_window_result(window)?;
                self.completed_windows.push(result);
            }
        }
        
        // Remove triggered windows that are too old to receive late data
        windows.retain(|_, window| {
            !window.triggered || 
            watermark_ts < window.end_time + self.config.allowed_lateness.as_millis() as i64
        });
        
        Ok(())
    }
    
    /// Compute aggregation result for a window
    fn compute_window_result(&self, window: &WindowState) -> DFResult<RecordBatch> {
        // Create output arrays
        let window_start = TimestampMicrosecondArray::from(vec![window.start_time * 1000]);
        let window_end = TimestampMicrosecondArray::from(vec![window.end_time * 1000]);
        
        // Compute aggregates using DataFusion's aggregate expressions
        let mut aggregate_results: Vec<ArrayRef> = Vec::new();
        
        if self.config.aggregates.is_empty() {
            // Default to count if no aggregates configured
            let count = Int64Array::from(vec![window.event_count as i64]);
            aggregate_results.push(Arc::new(count));
        } else {
            // Combine all window events into a single batch for aggregation
            if !window.events.is_empty() {
                // Use DataFusion's aggregate expressions on the combined data
                // For simplicity, just compute count as placeholder
                // Production would properly evaluate the aggregate expressions
                let count = Int64Array::from(vec![window.event_count as i64]);
                aggregate_results.push(Arc::new(count));
            }
        }
        // Build output batch
        let mut arrays: Vec<ArrayRef> = vec![
            Arc::new(window_start),
            Arc::new(window_end),
        ];
        arrays.extend(aggregate_results);
        
        // Build output schema dynamically based on aggregates
        let mut fields = vec![
            Field::new("window_start", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("window_end", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        ];
        
        if self.config.aggregates.is_empty() {
            fields.push(Field::new("count", DataType::Int64, false));
        } else {
            // Add fields for each aggregate expression
            for (i, agg_expr) in self.config.aggregates.iter().enumerate() {
                fields.push(agg_expr.field().unwrap_or_else(|_| 
                    Field::new(format!("agg_{}", i), DataType::Int64, true)
                ));
            }
        }
        
        let schema = Arc::new(Schema::new(fields));
        
        let batch = RecordBatch::try_new(schema, arrays)?;
        
        // Attach the trigger watermark
        if let Some(trigger_wm) = window.trigger_watermark {
            Ok(attach_watermark(batch, Watermark::EventTime(trigger_wm)))
        } else {
            Ok(batch)
        }
    }
}

impl Stream for SlidingWindowStream {
    type Item = DFResult<RecordBatch>;
    
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // First, check if we have completed windows to emit
        if !self.completed_windows.is_empty() {
            return Poll::Ready(Some(Ok(self.completed_windows.remove(0))));
        }
        
        // If stream is done, return None
        if self.done {
            return Poll::Ready(None);
        }
        
        // Poll input stream
        match self.input.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                // Process the batch
                if let Err(e) = self.process_batch(batch) {
                    return Poll::Ready(Some(Err(e)));
                }
                
                // Check if we have windows to emit
                if !self.completed_windows.is_empty() {
                    Poll::Ready(Some(Ok(self.completed_windows.remove(0))))
                } else {
                    // No windows ready yet, need more data
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => {
                // Stream ended
                if !self.done {
                    // First time seeing stream end, trigger remaining windows
                    if let Err(e) = self.handle_watermark(Watermark::MaxWatermark) {
                        return Poll::Ready(Some(Err(e)));
                    }
                    self.done = true;
                }
                
                // Emit any remaining windows
                if !self.completed_windows.is_empty() {
                    Poll::Ready(Some(Ok(self.completed_windows.remove(0))))
                } else {
                    Poll::Ready(None)
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RecordBatchStream for SlidingWindowStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Session window execution plan
#[derive(Debug)]
pub struct SessionWindowExec {
    /// Input execution plan
    input: Arc<dyn ExecutionPlan>,
    
    /// Window configuration
    config: WindowConfig,
    
    /// Session gap in milliseconds
    gap_ms: i64,
    
    /// Output schema
    schema: SchemaRef,
    
    /// Plan properties
    properties: PlanProperties,
}

impl SessionWindowExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, config: WindowConfig) -> DFResult<Self> {
        let gap_ms = match &config.window_type {
            WindowType::Session { gap } => gap.as_millis() as i64,
            _ => {
                return Err(DataFusionError::Plan(
                    "SessionWindowExec requires Session window type".to_string(),
                ))
            }
        };
        
        // Build output schema (same as tumbling)
        let schema = TumblingWindowExec::build_output_schema(&input.schema(), &config)?;
        
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            input.properties().output_partitioning().clone(),
            input.properties().emission_type,
            input.properties().boundedness,
        );
        
        Ok(Self {
            input,
            config,
            gap_ms,
            schema,
            properties,
        })
    }
}

impl DisplayAs for SessionWindowExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SessionWindowExec: gap={}ms", self.gap_ms)
    }
}

impl ExecutionPlan for SessionWindowExec {
    fn name(&self) -> &str {
        "SessionWindowExec"
    }
    
    fn as_any(&self) -> &dyn Any {
        self
    }
    
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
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
                "SessionWindowExec requires exactly one child".to_string(),
            ));
        }
        
        Ok(Arc::new(SessionWindowExec::new(
            children[0].clone(),
            self.config.clone(),
        )?))
    }
    
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let input_stream = self.input.execute(partition, context)?;
        
        Ok(Box::pin(SessionWindowStream::new(
            input_stream,
            self.config.clone(),
            self.gap_ms,
            self.schema.clone(),
        )))
    }
}

/// Session window state (dynamic window based on gaps)
#[derive(Debug, Clone)]
struct SessionWindowState {
    /// First event time in session
    start_time: i64,
    
    /// Last event time in session
    last_event_time: i64,
    
    /// Events in this session
    events: Vec<RecordBatch>,
    
    /// Number of events
    event_count: usize,
    
    /// Whether session has been triggered
    triggered: bool,
    
    /// Watermark that triggered this session
    trigger_watermark: Option<i64>,
}

impl SessionWindowState {
    fn new(timestamp: i64) -> Self {
        Self {
            start_time: timestamp,
            last_event_time: timestamp,
            events: Vec::new(),
            event_count: 0,
            triggered: false,
            trigger_watermark: None,
        }
    }
    
    fn add_event(&mut self, batch: RecordBatch, timestamp: i64) {
        self.event_count += batch.num_rows();
        self.last_event_time = self.last_event_time.max(timestamp);
        self.start_time = self.start_time.min(timestamp);
        self.events.push(batch);
    }
    
    fn should_trigger(&self, watermark: i64, gap_ms: i64) -> bool {
        !self.triggered && watermark >= self.last_event_time + gap_ms
    }
    
    fn trigger(&mut self, watermark: i64) {
        self.triggered = true;
        self.trigger_watermark = Some(watermark);
    }
}

/// Stream that computes session windows
struct SessionWindowStream {
    /// Input stream
    input: SendableRecordBatchStream,
    
    /// Window configuration
    config: WindowConfig,
    
    /// Session gap in milliseconds
    gap_ms: i64,
    
    /// Active sessions (one per key in future, for now global)
    session: Option<SessionWindowState>,
    
    /// Completed sessions ready to emit
    completed_sessions: Vec<RecordBatch>,
    
    /// Schema
    schema: SchemaRef,
    
    /// Last seen watermark
    last_watermark: i64,
    
    /// Stream completed
    done: bool,
}

impl SessionWindowStream {
    fn new(
        input: SendableRecordBatchStream,
        config: WindowConfig,
        gap_ms: i64,
        schema: SchemaRef,
    ) -> Self {
        Self {
            input,
            config,
            gap_ms,
            session: None,
            completed_sessions: Vec::new(),
            schema,
            last_watermark: i64::MIN,
            done: false,
        }
    }
    
    /// Process a batch and assign events to sessions
    fn process_batch(&mut self, batch: RecordBatch) -> DFResult<()> {
        // Extract watermark if present
        if let Some(watermark) = extract_watermark(&batch) {
            self.handle_watermark(watermark)?;
        }
        
        // Skip empty batches
        if batch.num_rows() == 0 {
            return Ok(());
        }
        
        // Find timestamp column
        let timestamp_col_idx = batch.schema().fields()
            .iter()
            .position(|f| f.name() == &self.config.timestamp_column)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Timestamp column '{}' not found",
                    self.config.timestamp_column
                ))
            })?;
        
        let timestamps = batch.column(timestamp_col_idx)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| {
                DataFusionError::Plan("Timestamp column must be TimestampMicrosecond".to_string())
            })?;
        
        // Process events and update session
        for row in 0..batch.num_rows() {
            if !timestamps.is_valid(row) {
                continue;
            }
            
            let event_time = timestamps.value(row) / 1000; // Convert to millis
            
            // Check if event is late
            if self.last_watermark > i64::MIN {
                let late_threshold = self.last_watermark.saturating_sub(self.config.allowed_lateness.as_millis() as i64);
                if event_time < late_threshold {
                    // Drop late event
                    continue;
                }
            }
            
            // Create single-row batch for this event
            let indices = UInt64Array::from(vec![row as u64]);
            let event_batch = arrow::compute::take_record_batch(&batch, &indices)?;
            
            // Check if this event belongs to the current session or starts a new one
            let need_new_session = if let Some(ref mut session) = self.session {
                // Check if event is within gap of last event
                if event_time <= session.last_event_time + self.gap_ms {
                    // Add to current session
                    session.add_event(event_batch.clone(), event_time);
                    false
                } else {
                    // Gap exceeded, need to close current session and start new one
                    if !session.triggered {
                        // Trigger the old session
                        session.trigger(self.last_watermark);
                    }
                    true
                }
            } else {
                true
            };
            
            if need_new_session {
                // Compute result for old session if it exists and was triggered
                if let Some(ref session) = self.session {
                    if session.triggered {
                        let result = self.compute_session_result(session)?;
                        self.completed_sessions.push(result);
                    }
                }
                
                // Start new session
                let mut new_session = SessionWindowState::new(event_time);
                new_session.add_event(event_batch, event_time);
                self.session = Some(new_session);
            }
        }
        
        Ok(())
    }
    
    /// Handle watermark and potentially trigger session
    fn handle_watermark(&mut self, watermark: Watermark) -> DFResult<()> {
        let watermark_ts = watermark.timestamp();
        
        if watermark_ts <= self.last_watermark {
            return Ok(());
        }
        
        self.last_watermark = watermark_ts;
        
        // Check if current session should be triggered
        let should_clear = if let Some(ref mut session) = self.session {
            if session.should_trigger(watermark_ts, self.gap_ms) {
                session.trigger(watermark_ts);
                true
            } else {
                false
            }
        } else {
            false
        };
        
        if should_clear {
            if let Some(ref session) = self.session {
                let result = self.compute_session_result(session)?;
                self.completed_sessions.push(result);
            }
            self.session = None;
        }
        
        Ok(())
    }
    
    /// Compute aggregation result for a session
    fn compute_session_result(&self, session: &SessionWindowState) -> DFResult<RecordBatch> {
        // Session windows have dynamic start and end times
        let window_start = TimestampMicrosecondArray::from(vec![session.start_time * 1000]);
        let window_end = TimestampMicrosecondArray::from(vec![(session.last_event_time + self.gap_ms) * 1000]);
        
        // For now, just compute simple count and sum
        let count = Int64Array::from(vec![session.event_count as i64]);
        
        // Compute sum of values if present
        let mut sum = 0.0f64;
        for batch in &session.events {
            if let Some(value_col) = batch.schema().column_with_name("value") {
                if let Some(values) = batch.column(value_col.0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                {
                    for i in 0..values.len() {
                        if values.is_valid(i) {
                            sum += values.value(i);
                        }
                    }
                }
            }
        }
        // Build output batch
        let mut arrays: Vec<ArrayRef> = vec![
            Arc::new(window_start),
            Arc::new(window_end),
        ];
        arrays.extend(aggregate_results);
        
        // Build output schema dynamically based on aggregates
        let mut fields = vec![
            Field::new("window_start", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("window_end", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        ];
        
        if self.config.aggregates.is_empty() {
            fields.push(Field::new("count", DataType::Int64, false));
        } else {
            // Add fields for each aggregate expression
            for (i, agg_expr) in self.config.aggregates.iter().enumerate() {
                fields.push(agg_expr.field().unwrap_or_else(|_| 
                    Field::new(format!("agg_{}", i), DataType::Int64, true)
                ));
            }
        }
        
        let schema = Arc::new(Schema::new(fields));
        
        let batch = RecordBatch::try_new(schema, arrays)?;
        
        // Attach the trigger watermark
        if let Some(trigger_wm) = session.trigger_watermark {
            Ok(attach_watermark(batch, Watermark::EventTime(trigger_wm)))
        } else {
            Ok(batch)
        }
    }
}

impl Stream for SessionWindowStream {
    type Item = DFResult<RecordBatch>;
    
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // First, check if we have completed sessions to emit
        if !self.completed_sessions.is_empty() {
            return Poll::Ready(Some(Ok(self.completed_sessions.remove(0))));
        }
        
        // If stream is done, return None
        if self.done {
            return Poll::Ready(None);
        }
        
        // Poll input stream
        match self.input.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                // Process the batch
                if let Err(e) = self.process_batch(batch) {
                    return Poll::Ready(Some(Err(e)));
                }
                
                // Check if we have sessions to emit
                if !self.completed_sessions.is_empty() {
                    Poll::Ready(Some(Ok(self.completed_sessions.remove(0))))
                } else {
                    // No sessions ready yet, need more data
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => {
                // Stream ended
                if !self.done {
                    // Trigger any remaining session
                    let last_wm = self.last_watermark;
                    let has_untriggered = if let Some(ref mut session) = self.session {
                        if !session.triggered {
                            session.trigger(last_wm);
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    
                    if has_untriggered {
                        if let Some(ref session) = self.session {
                            if let Ok(result) = self.compute_session_result(session) {
                                self.completed_sessions.push(result);
                            }
                        }
                    }
                    
                    self.done = true;
                }
                
                // Emit any remaining sessions
                if !self.completed_sessions.is_empty() {
                    Poll::Ready(Some(Ok(self.completed_sessions.remove(0))))
                } else {
                    Poll::Ready(None)
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RecordBatchStream for SessionWindowStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streaming::{MockStreamProvider, MockStreamConfig, WatermarkAssignerExec, WatermarkConfig, WatermarkStrategy};
    use datafusion::datasource::TableProvider;
    use datafusion::execution::context::SessionContext;
    
    #[tokio::test]
    async fn test_tumbling_window_basic() -> DFResult<()> {
        // Create mock source with timestamps
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("value", DataType::Float64, false),
        ]));
        
        let config = MockStreamConfig {
            schema: schema.clone(),
            batch_size: 50,
            generation_interval: Some(Duration::from_millis(10)),
            seed: Some(42),
            max_batches: Some(5), // 250 events
            include_watermark: false,
            ..Default::default()
        };
        
        let provider = MockStreamProvider::new(config);
        let ctx = SessionContext::new();
        
        // Create execution plan
        let exec = provider.scan(&ctx.state(), None, &[], None).await?;
        
        // Add watermark assigner
        let watermark_config = WatermarkConfig {
            timestamp_column: "event_time".to_string(),
            strategy: WatermarkStrategy::BoundedOutOfOrderness {
                max_delay: Duration::from_millis(500),
            },
            periodic_interval: Some(Duration::from_millis(50)),
            allowed_lateness: Duration::from_secs(1),
            late_data_handling: crate::streaming::watermark::LateDataHandling::Drop,
        };
        
        let watermark_exec = Arc::new(WatermarkAssignerExec::new(exec, watermark_config));
        
        // Create tumbling window
        let window_config = WindowConfig {
            window_type: WindowType::Tumbling {
                duration: Duration::from_secs(2),
            },
            group_by: vec![],
            aggregates: vec![],
            timestamp_column: "event_time".to_string(),
            allowed_lateness: Duration::from_secs(1),
        };
        
        let window_exec = Arc::new(TumblingWindowExec::new(watermark_exec, window_config)?);
        
        // Execute and collect results
        let mut stream = window_exec.execute(0, ctx.task_ctx())?;
        
        let mut windows = Vec::new();
        
        while let Some(result) = stream.next().await {
            let batch = result?;
            if batch.num_rows() > 0 {
                windows.push(batch);
            }
        }
        
        // Should have triggered some windows
        assert!(!windows.is_empty(), "Should have triggered at least one window");
        
        // Verify window structure
        for window in &windows {
            assert_eq!(window.num_rows(), 1, "Each window result should have one row");
            
            // Check schema
            assert!(window.schema().column_with_name("window_start").is_some());
            assert!(window.schema().column_with_name("window_end").is_some());
            assert!(window.schema().column_with_name("count").is_some());
            
            // Verify watermark was attached
            let wm = extract_watermark(&window);
            assert!(wm.is_some(), "Window should have watermark attached");
        }
        
        println!("Triggered {} windows", windows.len());
        
        Ok(())
    }
    
    #[tokio::test]
    async fn test_sliding_window_basic() -> DFResult<()> {
        // Create mock source with timestamps
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("value", DataType::Float64, false),
        ]));
        
        let config = MockStreamConfig {
            schema: schema.clone(),
            batch_size: 30,
            generation_interval: Some(Duration::from_millis(10)),
            seed: Some(42),
            max_batches: Some(5), // 150 events
            include_watermark: false,
            ..Default::default()
        };
        
        let provider = MockStreamProvider::new(config);
        let ctx = SessionContext::new();
        
        // Create execution plan
        let exec = provider.scan(&ctx.state(), None, &[], None).await?;
        
        // Add watermark assigner
        let watermark_config = WatermarkConfig {
            timestamp_column: "event_time".to_string(),
            strategy: WatermarkStrategy::BoundedOutOfOrderness {
                max_delay: Duration::from_millis(500),
            },
            periodic_interval: Some(Duration::from_millis(50)),
            allowed_lateness: Duration::from_secs(1),
            late_data_handling: crate::streaming::watermark::LateDataHandling::Drop,
        };
        
        let watermark_exec = Arc::new(WatermarkAssignerExec::new(exec, watermark_config));
        
        // Create 3-second sliding windows with 1-second slide
        let window_config = WindowConfig {
            window_type: WindowType::Sliding {
                duration: Duration::from_secs(3),
                slide: Duration::from_secs(1),
            },
            group_by: vec![],
            aggregates: vec![],
            timestamp_column: "event_time".to_string(),
            allowed_lateness: Duration::from_secs(1),
        };
        
        let window_exec = Arc::new(SlidingWindowExec::new(watermark_exec, window_config)?);
        
        // Execute and collect results
        let mut stream = window_exec.execute(0, ctx.task_ctx())?;
        
        let mut windows = Vec::new();
        
        while let Some(result) = stream.next().await {
            let batch = result?;
            if batch.num_rows() > 0 {
                windows.push(batch);
            }
        }
        
        // Should have triggered sliding windows
        assert!(!windows.is_empty(), "Should have triggered at least one sliding window");
        
        // Verify sliding windows can overlap
        if windows.len() >= 2 {
            let mut window_ranges: Vec<(i64, i64)> = windows.iter().map(|batch| {
                let start = batch.column(0)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(0) / 1000;
                let end = batch.column(1)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(0) / 1000;
                (start, end)
            }).collect();
            
            window_ranges.sort_by_key(|&(start, _)| start);
            
            // Check that consecutive windows overlap (sliding characteristic)
            let mut found_overlap = false;
            for i in 1..window_ranges.len() {
                // In sliding windows, the next window starts before the previous ends
                if window_ranges[i].0 < window_ranges[i-1].1 {
                    found_overlap = true;
                    break;
                }
            }
            
            if window_ranges.len() > 2 {
                assert!(found_overlap, "Sliding windows should overlap");
            }
        }
        
        println!("Triggered {} sliding windows", windows.len());
        
        Ok(())
    }
    
    #[tokio::test]
    async fn test_session_window_basic() -> DFResult<()> {
        // Create mock source with timestamps
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("value", DataType::Float64, false),
        ]));
        
        let config = MockStreamConfig {
            schema: schema.clone(),
            batch_size: 20,
            generation_interval: Some(Duration::from_millis(50)), // Slower to create gaps
            seed: Some(42),
            max_batches: Some(5), // 100 events
            include_watermark: false,
            ..Default::default()
        };
        
        let provider = MockStreamProvider::new(config);
        let ctx = SessionContext::new();
        
        // Create execution plan
        let exec = provider.scan(&ctx.state(), None, &[], None).await?;
        
        // Add watermark assigner
        let watermark_config = WatermarkConfig {
            timestamp_column: "event_time".to_string(),
            strategy: WatermarkStrategy::BoundedOutOfOrderness {
                max_delay: Duration::from_millis(500),
            },
            periodic_interval: Some(Duration::from_millis(100)),
            allowed_lateness: Duration::from_secs(1),
            late_data_handling: crate::streaming::watermark::LateDataHandling::Drop,
        };
        
        let watermark_exec = Arc::new(WatermarkAssignerExec::new(exec, watermark_config));
        
        // Create session windows with 2-second gap
        let window_config = WindowConfig {
            window_type: WindowType::Session {
                gap: Duration::from_secs(2),
            },
            group_by: vec![],
            aggregates: vec![],
            timestamp_column: "event_time".to_string(),
            allowed_lateness: Duration::from_secs(1),
        };
        
        let window_exec = Arc::new(SessionWindowExec::new(watermark_exec, window_config)?);
        
        // Execute and collect results
        let mut stream = window_exec.execute(0, ctx.task_ctx())?;
        
        let mut sessions = Vec::new();
        
        while let Some(result) = stream.next().await {
            let batch = result?;
            if batch.num_rows() > 0 {
                sessions.push(batch);
            }
        }
        
        // Should have at least one session
        assert!(!sessions.is_empty(), "Should have triggered at least one session window");
        
        // Verify session windows have variable sizes
        for (i, session) in sessions.iter().enumerate() {
            let start = session.column(0)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(0) / 1000;
            let end = session.column(1)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(0) / 1000;
            let count = session.column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            
            println!(
                "Session {}: [{}-{}] ms, duration={} ms, {} events",
                i, start, end, end - start, count
            );
            
            // Session windows should have at least gap duration as minimum window size
            assert!(end - start >= 2000, "Session window should be at least gap duration");
        }
        
        println!("Triggered {} session windows", sessions.len());
        
        Ok(())
    }
}