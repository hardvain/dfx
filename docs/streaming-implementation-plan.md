# DFX Streaming Mode: Detailed Implementation Plan

## Executive Summary

This document provides a comprehensive implementation plan for adding streaming support to DFX. The approach leverages
DataFusion's `TableProvider` and `ExecutionPlan` traits, implementing streaming sources as TableProviders and
streaming-specific operators as LogicalPlan/ExecutionPlan extensions.

## Core Architecture Principles

1. **Unified TableProvider**: All data sources (batch and streaming) implement `TableProvider`
2. **Plan Extensions**: Streaming operators are `UserDefinedLogicalNode` extensions
3. **Infinite Streams**: Streaming ExecutionPlans produce streams that never terminate
4. **Metadata Propagation**: Watermarks and checkpoints flow through RecordBatch metadata
5. **State Isolation**: Per-key state partitioning for scalability

## Key Design Decisions

### Why Not Custom Stream Traits?

We use DataFusion's standard `SendableRecordBatchStream` rather than creating custom traits like `InfiniteStream`. The difference between batch and streaming is simple:

- **Batch Sources**: `Stream::poll_next()` eventually returns `Poll::Ready(None)` when data is exhausted
- **Streaming Sources**: `Stream::poll_next()` NEVER returns `Poll::Ready(None)` - infinite stream

This approach:
- Maintains compatibility with DataFusion's existing execution framework
- Avoids unnecessary abstractions
- Simplifies the implementation
- Allows seamless interoperability between batch and streaming

### Metadata Propagation Strategy

Rather than extending traits, we propagate streaming metadata (watermarks, checkpoint barriers) through RecordBatch schema metadata. This is clean, non-invasive, and works with DataFusion's existing infrastructure.

---

## Phase 1: Core Streaming Infrastructure

### 1.1 Streaming Execution Types

```rust
// Core streaming types
pub mod streaming {
    use arrow::record_batch::RecordBatch;
    use datafusion::physical_plan::SendableRecordBatchStream;
    use std::time::SystemTime;

    /// Metadata attached to streaming batches
    #[derive(Debug, Clone)]
    pub struct StreamMetadata {
        pub watermark: Option<SystemTime>,
        pub checkpoint_id: Option<u64>,
        pub source_partition: Option<u32>,
        pub batch_time: SystemTime,
    }

    /// Helper functions for metadata propagation
    /// Note: We use DataFusion's standard SendableRecordBatchStream
    /// The only difference is streaming sources never return None
    
    /// Attach metadata to RecordBatch via schema metadata
    pub fn attach_stream_metadata(
        batch: RecordBatch,
        metadata: StreamMetadata,
    ) -> Result<RecordBatch> {
        let mut schema_metadata = HashMap::new();
        
        if let Some(watermark) = metadata.watermark {
            schema_metadata.insert(
                "watermark".to_string(),
                watermark.duration_since(SystemTime::UNIX_EPOCH)?.as_nanos().to_string()
            );
        }
        
        if let Some(checkpoint_id) = metadata.checkpoint_id {
            schema_metadata.insert("checkpoint_id".to_string(), checkpoint_id.to_string());
        }
        
        // Create new schema with metadata
        let schema = Arc::new(Schema::new_with_metadata(
            batch.schema().fields().to_vec(),
            schema_metadata,
        ));
        
        Ok(RecordBatch::try_new(schema, batch.columns().to_vec())?)
    }
    
    /// Extract metadata from RecordBatch schema
    pub fn extract_stream_metadata(batch: &RecordBatch) -> StreamMetadata {
        let metadata = batch.schema().metadata();
        
        StreamMetadata {
            watermark: metadata.get("watermark")
                .and_then(|w| w.parse::<u128>().ok())
                .map(|nanos| SystemTime::UNIX_EPOCH + Duration::from_nanos(nanos as u64)),
            checkpoint_id: metadata.get("checkpoint_id")
                .and_then(|id| id.parse().ok()),
            source_partition: metadata.get("source_partition")
                .and_then(|p| p.parse().ok()),
            batch_time: SystemTime::now(),
        }
    }
}
```

### 1.2 Streaming Configuration

```rust
pub struct StreamingConfig {
    /// Micro-batch trigger interval
    pub trigger: Trigger,

    /// Checkpoint configuration
    pub checkpoint: CheckpointConfig,

    /// State backend configuration
    pub state_backend: StateBackendConfig,

    /// Watermark configuration
    pub watermark: WatermarkConfig,

    /// Resource limits
    pub resources: ResourceConfig,
}

pub enum Trigger {
    /// Process micro-batch at fixed intervals
    ProcessingTime(Duration),

    /// Process once and stop
    Once,

    /// Continuous processing (future)
    Continuous { latency_target: Duration },
}

pub struct CheckpointConfig {
    pub enabled: bool,
    pub interval: Duration,
    pub storage: CheckpointStorage,
    pub mode: CheckpointMode,
}

pub enum CheckpointMode {
    /// At-least-once delivery
    AtLeastOnce,

    /// Exactly-once with two-phase commit
    ExactlyOnce,
}

pub enum CheckpointStorage {
    FileSystem { path: PathBuf },
    S3 { bucket: String, prefix: String },
    Memory, // For testing
}
```

### 1.3 Streaming Engine Extension

```rust
impl DfxEngine {
    /// Create engine in streaming mode
    pub fn streaming(config: StreamingConfig) -> Result<Self> {
        let session = create_streaming_session()?;
        let state_backend = StateBackend::create(config.state_backend)?;
        let checkpoint_coordinator = CheckpointCoordinator::new(config.checkpoint)?;

        Ok(Self {
            ctx: Arc::new(session),
            mode: ExecutionMode::Streaming,
            state_backend: Some(state_backend),
            checkpoint_coordinator: Some(checkpoint_coordinator),
            streaming_config: Some(config),
        })
    }

    /// Start streaming execution
    pub async fn start_streaming(&self) -> Result<StreamHandle> {
        // Start checkpoint coordinator
        self.checkpoint_coordinator.start()?;

        // Start trigger scheduler
        let trigger_handle = self.start_trigger()?;

        // Return handle for monitoring
        Ok(StreamHandle {
            engine: self.clone(),
            trigger: trigger_handle,
        })
    }
}

/// Handle for controlling streaming execution
pub struct StreamHandle {
    engine: DfxEngine,
    trigger: TriggerHandle,
}

impl StreamHandle {
    pub async fn stop(&self) -> Result<()>;
    pub async fn await_termination(&self) -> Result<()>;
    pub fn metrics(&self) -> StreamMetrics;
}
```

---

## Phase 2: Streaming Sources (TableProviders)

### 2.1 Kafka Source

```rust
pub struct KafkaTableProvider {
    /// Kafka configuration
    config: KafkaSourceConfig,

    /// Arrow schema for the table
    schema: SchemaRef,

    /// Watermark configuration
    watermark_config: Option<WatermarkConfig>,

    /// Deserialization format
    format: MessageFormat,
}

pub struct KafkaSourceConfig {
    pub brokers: Vec<String>,
    pub topic: String,
    pub consumer_group: Option<String>,
    pub start_offset: StartOffset,
    pub fetch_config: FetchConfig,
    pub auth: Option<KafkaAuth>,
}

pub enum StartOffset {
    Earliest,
    Latest,
    Timestamp(SystemTime),
    GroupOffset, // Resume from consumer group
}

pub enum MessageFormat {
    Json { schema: Option<String> },
    Avro { schema_registry: String },
    Protobuf { descriptor: Vec<u8> },
    Raw,
}

#[async_trait]
impl TableProvider for KafkaTableProvider {
    fn as_any(&self) -> &dyn Any;

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &SessionState,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(KafkaStreamExec::new(
            self.config.clone(),
            self.schema.clone(),
            projection.cloned(),
            self.watermark_config.clone(),
            self.format.clone(),
        )?))
    }
}
```

### 2.2 Kafka Streaming Execution

```rust
pub struct KafkaStreamExec {
    /// Kafka consumer
    consumer: Arc<StreamConsumer>,

    /// Schema and projection
    schema: SchemaRef,
    projection: Option<Vec<usize>>,

    /// Watermark generator
    watermark_generator: Option<Box<dyn WatermarkGenerator>>,

    /// Metrics
    metrics: ExecutionPlanMetricsSet,
}

impl ExecutionPlan for KafkaStreamExec {
    fn as_any(&self) -> &dyn Any;

    fn schema(&self) -> SchemaRef;

    fn output_partitioning(&self) -> Partitioning;

    fn output_ordering(&self) -> Option<&[PhysicalSortExpr]>;

    fn children(&self) -> Vec<Arc<dyn ExecutionPlan>>;

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        Ok(Box::pin(KafkaStream::new(
            self.consumer.clone(),
            partition,
            self.schema.clone(),
            self.projection.clone(),
            self.watermark_generator.clone(),
            context,
        )?))
    }

    fn statistics(&self) -> Result<Statistics>;
}

/// Streaming source that produces infinite stream of batches
/// Uses standard futures::Stream trait - no custom traits needed
struct KafkaStream {
    consumer: Arc<StreamConsumer>,
    partition: usize,
    schema: SchemaRef,
    watermark_generator: Option<Box<dyn WatermarkGenerator>>,
    current_watermark: Option<SystemTime>,
    buffer: Vec<Message>,
    context: Arc<TaskContext>,
}

// Standard futures::Stream implementation
impl Stream for KafkaStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        // Key difference from batch sources:
        // Batch sources eventually return Poll::Ready(None)
        // Streaming sources NEVER return Poll::Ready(None)
        
        // 1. Poll Kafka for messages
        // 2. Accumulate into batch
        // 3. Generate watermark
        // 4. Attach metadata using attach_stream_metadata()
        // 5. Return Poll::Ready(Some(batch)) or Poll::Pending
        // NEVER return Poll::Ready(None)
    }
}

// Standard DataFusion trait
impl RecordBatchStream for KafkaStream {
    fn schema(&self) -> SchemaRef;
}
```

### 2.3 Other Streaming Sources

```rust
/// Kinesis source
pub struct KinesisTableProvider {
    stream_name: String,
    region: String,
    start_position: StartPosition,
    schema: SchemaRef,
}

/// File watcher source (for testing)
pub struct FileWatcherTableProvider {
    path: PathBuf,
    format: FileFormat,
    poll_interval: Duration,
    schema: SchemaRef,
}

/// WebSocket source
pub struct WebSocketTableProvider {
    url: String,
    reconnect: bool,
    schema: SchemaRef,
}

/// Rate-limited source (for testing)
pub struct RateLimitedTableProvider {
    base_provider: Arc<dyn TableProvider>,
    rate: usize, // Records per second
}
```

---

## Phase 2.5: Watermark System

### Architecture Decision: Hybrid Approach

Based on analysis of Arroyo, Flink, and Spark Structured Streaming, we'll use a **hybrid approach** for watermark handling:

#### Comparison of Approaches

| System | Approach | Implementation | Pros | Cons |
|--------|----------|---------------|------|------|
| **Arroyo** | Operator-embedded | Code generation, watermarks compiled into operators | Zero overhead, optimal performance | Requires code generation |
| **Flink** | Operator-embedded | All operators implement watermark interfaces | Consistent, predictable | Must modify all operators |
| **Spark** | Wrapper-based | Watermark nodes in logical plan | Works with existing operators | Additional wrapper overhead |
| **DFX (Ours)** | Hybrid | Metadata for existing ops, embedded for new streaming ops | Works with DataFusion, efficient | Two patterns to maintain |

#### Our Implementation Strategy

1. **Metadata-based for existing DataFusion operators**: Watermarks flow through RecordBatch metadata
   - FilterExec, ProjectionExec, etc. pass watermarks unchanged
   - No modifications to DataFusion core required

2. **Embedded for new streaming operators**: Watermark logic built into operator
   - TumblingWindowExec, SlidingWindowExec have watermark handling
   - Direct access to watermark for triggering decisions

3. **Wrapper operators only for specific needs**:
   - WatermarkAssignerExec: Injects watermarks into stream
   - WatermarkFilterExec: Drops late data based on watermarks

#### Watermark Propagation Flow

```
KafkaSourceExec (generates watermarks)
    ↓ [watermark in metadata]
FilterExec (passes through unchanged)
    ↓ [watermark in metadata]
WatermarkAssignerExec (updates watermark based on strategy)
    ↓ [watermark in metadata]
TumblingWindowExec (reads watermark, triggers windows)
    ↓ [watermark in metadata]
SinkExec
```

### Watermark Core Types

```rust
/// Watermark representation
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Watermark {
    /// Event time watermark (milliseconds since epoch)
    EventTime(i64),
    /// No more data will arrive (end of stream)
    MaxWatermark,
}

/// Watermark generation strategy
pub enum WatermarkStrategy {
    /// Fixed delay behind maximum observed timestamp
    BoundedOutOfOrderness { 
        max_delay: Duration 
    },
    
    /// Monotonically increasing timestamps (no late data)
    AscendingTimestamps,
    
    /// Periodic watermark generation
    Periodic { 
        interval: Duration,
        extractor: Box<dyn TimestampExtractor>,
    },
    
    /// Custom watermark generator
    Custom(Box<dyn WatermarkGenerator>),
    
    /// No watermarks generated
    NoWatermarks,
}

/// Trait for watermark generation
pub trait WatermarkGenerator: Send + Sync {
    /// Called for each event to potentially update watermark
    fn on_event(&mut self, timestamp: i64, current_watermark: i64) -> Option<Watermark>;
    
    /// Called periodically to emit watermarks
    fn on_periodic_emit(&mut self, current_time: i64) -> Option<Watermark>;
}

/// Bounded out-of-orderness implementation
pub struct BoundedOutOfOrdernessGenerator {
    max_delay: Duration,
    max_timestamp: i64,
    last_emitted_watermark: i64,
}

impl WatermarkGenerator for BoundedOutOfOrdernessGenerator {
    fn on_event(&mut self, timestamp: i64, _current_watermark: i64) -> Option<Watermark> {
        self.max_timestamp = self.max_timestamp.max(timestamp);
        let potential_watermark = self.max_timestamp - self.max_delay.as_millis() as i64;
        
        if potential_watermark > self.last_emitted_watermark {
            self.last_emitted_watermark = potential_watermark;
            Some(Watermark::EventTime(potential_watermark))
        } else {
            None
        }
    }
    
    fn on_periodic_emit(&mut self, _current_time: i64) -> Option<Watermark> {
        // For bounded out-of-orderness, we emit on events
        None
    }
}
```

### Watermark Propagation Utilities

```rust
/// Extract watermark from RecordBatch metadata
pub fn extract_watermark(batch: &RecordBatch) -> Option<Watermark> {
    batch.schema()
        .metadata()
        .get("watermark")
        .and_then(|w| w.parse::<i64>().ok())
        .map(Watermark::EventTime)
}

/// Attach watermark to RecordBatch metadata
pub fn attach_watermark(batch: RecordBatch, watermark: Watermark) -> RecordBatch {
    let mut metadata = batch.schema().metadata().clone();
    
    match watermark {
        Watermark::EventTime(ts) => {
            metadata.insert("watermark".to_string(), ts.to_string());
        }
        Watermark::MaxWatermark => {
            metadata.insert("watermark".to_string(), "MAX".to_string());
        }
    }
    
    let schema = Arc::new(Schema::new_with_metadata(
        batch.schema().fields().to_vec(),
        metadata,
    ));
    
    RecordBatch::try_new(schema, batch.columns().to_vec()).unwrap()
}

/// Multiple input watermark alignment
pub struct WatermarkAligner {
    input_watermarks: Vec<Option<i64>>,
    alignment_strategy: AlignmentStrategy,
}

pub enum AlignmentStrategy {
    /// Use minimum watermark from all inputs
    MinWatermark,
    /// Use maximum watermark from all inputs
    MaxWatermark,
    /// Wait for all inputs to have watermarks
    WaitForAll,
}

impl WatermarkAligner {
    pub fn update_input(&mut self, input_idx: usize, watermark: Option<i64>) {
        self.input_watermarks[input_idx] = watermark;
    }
    
    pub fn compute_output_watermark(&self) -> Option<i64> {
        match self.alignment_strategy {
            AlignmentStrategy::MinWatermark => {
                self.input_watermarks
                    .iter()
                    .filter_map(|&w| w)
                    .min()
            }
            AlignmentStrategy::MaxWatermark => {
                self.input_watermarks
                    .iter()
                    .filter_map(|&w| w)
                    .max()
            }
            AlignmentStrategy::WaitForAll => {
                if self.input_watermarks.iter().all(|w| w.is_some()) {
                    self.input_watermarks
                        .iter()
                        .filter_map(|&w| w)
                        .min()
                } else {
                    None
                }
            }
        }
    }
}
```

---

## Phase 3: Streaming Operators (Plan Extensions)

### 3.1 Logical Plan Nodes

```rust
/// Base trait for streaming logical nodes
pub trait StreamingLogicalNode: UserDefinedLogicalNodeCore {
    /// Is this a stateful operator?
    fn is_stateful(&self) -> bool;

    /// Required state backend features
    fn required_state_features(&self) -> StateFeatures;
}

/// Key-by operation for partitioning
#[derive(Debug, Clone)]
pub struct KeyByNode {
    pub input: LogicalPlan,
    pub keys: Vec<String>,
    pub schema: DFSchemaRef,
}

impl UserDefinedLogicalNodeCore for KeyByNode {
    fn name(&self) -> &str { "KeyBy" }
    fn inputs(&self) -> Vec<&LogicalPlan>;
    fn schema(&self) -> &DFSchemaRef;
    fn expressions(&self) -> Vec<Expr>;
    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result;
    fn from_template(&self, exprs: &[Expr], inputs: &[LogicalPlan]) -> Self;
}

/// Watermark generation
#[derive(Debug, Clone)]
pub struct WatermarkNode {
    pub input: LogicalPlan,
    pub time_column: String,
    pub max_delay: Duration,
    pub schema: DFSchemaRef,
}

/// Window aggregation
#[derive(Debug, Clone)]
pub struct WindowAggregateNode {
    pub input: LogicalPlan,
    pub window: WindowType,
    pub time_column: String,
    pub group_expr: Vec<Expr>,
    pub aggr_expr: Vec<Expr>,
    pub schema: DFSchemaRef,
}

#[derive(Debug, Clone)]
pub enum WindowType {
    Tumbling { size: Duration },
    Sliding { size: Duration, slide: Duration },
    Session { gap: Duration },
}

/// Stream-stream join
#[derive(Debug, Clone)]
pub struct StreamJoinNode {
    pub left: LogicalPlan,
    pub right: LogicalPlan,
    pub on: Vec<(String, String)>,
    pub join_type: JoinType,
    pub time_constraints: Option<TimeConstraints>,
    pub schema: DFSchemaRef,
}

#[derive(Debug, Clone)]
pub struct TimeConstraints {
    pub left_time_column: String,
    pub right_time_column: String,
    pub lower_bound: Duration,
    pub upper_bound: Duration,
}

/// Pattern detection (CEP)
#[derive(Debug, Clone)]
pub struct PatternMatchNode {
    pub input: LogicalPlan,
    pub pattern: Pattern,
    pub within: Option<Duration>,
    pub schema: DFSchemaRef,
}

/// Streaming sink
#[derive(Debug, Clone)]
pub struct StreamSinkNode {
    pub input: LogicalPlan,
    pub sink: SinkConfig,
    pub mode: OutputMode,
    pub schema: DFSchemaRef,
}

pub enum OutputMode {
    Append,    // Only new rows
    Update,    // Updated rows
    Complete,  // All rows
}
```

### 3.2 Physical Plan Executors

```rust
/// Key-by physical operator
pub struct KeyByExec {
    input: Arc<dyn ExecutionPlan>,
    keys: Vec<Arc<dyn PhysicalExpr>>,
    partitions: usize,
}

impl ExecutionPlan for KeyByExec {
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // Partition data by key
        // Route records to correct partition
        // Maintain key-based routing table
    }
}

/// Watermark physical operator
pub struct WatermarkExec {
    input: Arc<dyn ExecutionPlan>,
    time_column_idx: usize,
    max_delay: Duration,
    generator: Arc<dyn WatermarkGenerator>,
}

impl ExecutionPlan for WatermarkExec {
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // Extract timestamps
        // Generate watermarks
        // Attach to metadata
        // Filter late data
    }
}

/// Window aggregation physical operator
pub struct WindowAggregateExec {
    input: Arc<dyn ExecutionPlan>,
    window: WindowType,
    time_column_idx: usize,
    group_expr: Vec<Arc<dyn PhysicalExpr>>,
    aggr_expr: Vec<Arc<dyn AggregateExpr>>,
    state: Arc<WindowState>,
}

impl ExecutionPlan for WindowAggregateExec {
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // Assign records to windows
        // Update window state
        // Emit results when window fires
        // Handle late data
    }
}

/// Stream join physical operator
pub struct StreamJoinExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: Vec<(usize, usize)>,
    join_type: JoinType,
    time_constraints: Option<TimeConstraints>,
    left_state: Arc<JoinState>,
    right_state: Arc<JoinState>,
}

/// Pattern match physical operator
pub struct PatternMatchExec {
    input: Arc<dyn ExecutionPlan>,
    pattern: CompiledPattern,
    state: Arc<PatternState>,
}
```

### 3.3 Extension Planner

```rust
pub struct StreamingExtensionPlanner;

#[async_trait]
impl ExtensionPlanner for StreamingExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // Convert streaming logical nodes to physical

        if let Some(key_by) = node.as_any().downcast_ref::<KeyByNode>() {
            return plan_key_by(key_by, physical_inputs, session_state);
        }

        if let Some(watermark) = node.as_any().downcast_ref::<WatermarkNode>() {
            return plan_watermark(watermark, physical_inputs, session_state);
        }

        if let Some(window) = node.as_any().downcast_ref::<WindowAggregateNode>() {
            return plan_window_aggregate(window, physical_inputs, session_state);
        }

        if let Some(join) = node.as_any().downcast_ref::<StreamJoinNode>() {
            return plan_stream_join(join, physical_inputs, session_state);
        }

        if let Some(pattern) = node.as_any().downcast_ref::<PatternMatchNode>() {
            return plan_pattern_match(pattern, physical_inputs, session_state);
        }

        if let Some(sink) = node.as_any().downcast_ref::<StreamSinkNode>() {
            return plan_stream_sink(sink, physical_inputs, session_state);
        }

        Ok(None)
    }
}

/// Create streaming session with custom planner
pub fn create_streaming_session() -> Result<SessionContext> {
    let config = SessionConfig::new()
        .with_batch_size(1024)
        .with_target_partitions(4);

    let runtime = Arc::new(RuntimeEnv::default());

    let planner = DefaultPhysicalPlanner::with_extension_planners(vec![
        Arc::new(StreamingExtensionPlanner),
    ]);

    let state = SessionState::with_config_rt_planner(
        config,
        runtime,
        Arc::new(planner),
    );

    Ok(SessionContext::new_with_state(state))
}
```

---

## Phase 4: State Management

### 4.1 State Backend Abstraction

```rust
pub trait StateBackend: Send + Sync {
    /// Create a keyed state store
    fn create_keyed_state<K, V>(
        &self,
        name: &str,
    ) -> Result<Arc<dyn KeyedStateStore<K, V>>>
    where
        K: StateKey,
        V: StateValue;

    /// Create operator state
    fn create_operator_state<T>(
        &self,
        name: &str,
    ) -> Result<Arc<dyn OperatorStateStore<T>>>
    where
        T: StateValue;

    /// Checkpoint all state
    async fn checkpoint(&self, id: CheckpointId) -> Result<CheckpointHandle>;

    /// Restore from checkpoint
    async fn restore(&self, handle: CheckpointHandle) -> Result<()>;

    /// Clean up old state
    async fn cleanup(&self, keep_checkpoints: usize) -> Result<()>;
}

pub trait StateKey: Hash + Eq + Clone + Send + Sync + 'static {
    fn encode(&self) -> Vec<u8>;
    fn decode(bytes: &[u8]) -> Result<Self>;
}

pub trait StateValue: Clone + Send + Sync + 'static {
    fn encode(&self) -> Vec<u8>;
    fn decode(bytes: &[u8]) -> Result<Self>;
}
```

### 4.2 State Types

```rust
/// Keyed state store (partitioned by key)
pub trait KeyedStateStore<K: StateKey, V: StateValue>: Send + Sync {
    /// Get value for key
    async fn get(&self, key: &K) -> Result<Option<V>>;

    /// Set value for key
    async fn put(&self, key: &K, value: V) -> Result<()>;

    /// Delete key
    async fn delete(&self, key: &K) -> Result<()>;

    /// Iterate over all keys
    fn iter(&self) -> Box<dyn Iterator<Item=(K, V)> + '_>;

    /// Clear all state
    async fn clear(&self) -> Result<()>;
}

/// Value state (single value per key)
pub struct ValueState<T: StateValue> {
    store: Arc<dyn KeyedStateStore<Vec<u8>, T>>,
    namespace: Vec<u8>,
}

impl<T: StateValue> ValueState<T> {
    pub async fn get(&self) -> Result<Option<T>>;
    pub async fn set(&mut self, value: T) -> Result<()>;
    pub async fn clear(&mut self) -> Result<()>;
}

/// List state (list of values per key)
pub struct ListState<T: StateValue> {
    store: Arc<dyn KeyedStateStore<Vec<u8>, Vec<T>>>,
    namespace: Vec<u8>,
}

impl<T: StateValue> ListState<T> {
    pub async fn get(&self) -> Result<Vec<T>>;
    pub async fn add(&mut self, value: T) -> Result<()>;
    pub async fn add_all(&mut self, values: Vec<T>) -> Result<()>;
    pub async fn clear(&mut self) -> Result<()>;
}

/// Map state (key-value pairs per key)
pub struct MapState<K: StateKey, V: StateValue> {
    store: Arc<dyn KeyedStateStore<Vec<u8>, HashMap<K, V>>>,
    namespace: Vec<u8>,
}

impl<K: StateKey, V: StateValue> MapState<K, V> {
    pub async fn get(&self, key: &K) -> Result<Option<V>>;
    pub async fn put(&mut self, key: K, value: V) -> Result<()>;
    pub async fn remove(&mut self, key: &K) -> Result<()>;
    pub async fn contains(&self, key: &K) -> Result<bool>;
    pub async fn entries(&self) -> Result<HashMap<K, V>>;
    pub async fn clear(&mut self) -> Result<()>;
}

/// Aggregating state
pub struct AggregatingState<I: StateValue, O: StateValue> {
    store: Arc<dyn KeyedStateStore<Vec<u8>, O>>,
    aggregator: Box<dyn StateAggregator<I, O>>,
    namespace: Vec<u8>,
}

pub trait StateAggregator<I, O>: Send + Sync {
    fn add(&mut self, value: I) -> Result<()>;
    fn get_result(&self) -> O;
    fn merge(&mut self, other: O) -> Result<()>;
}
```

### 4.3 State Backends Implementation

```rust
/// In-memory state backend
pub struct InMemoryStateBackend {
    stores: Arc<RwLock<HashMap<String, Arc<dyn Any + Send + Sync>>>>,
}

impl StateBackend for InMemoryStateBackend {
    // Simple HashMap-based implementation
    // Good for development and small state
}

/// RocksDB state backend
pub struct RocksDBStateBackend {
    db: Arc<rocksdb::DB>,
    options: RocksDBOptions,
}

pub struct RocksDBOptions {
    pub path: PathBuf,
    pub cache_size: usize,
    pub write_buffer_size: usize,
    pub max_open_files: i32,
    pub compaction_style: CompactionStyle,
}

impl StateBackend for RocksDBStateBackend {
    // RocksDB-based implementation
    // Efficient for large state
    // Supports incremental checkpointing
}

/// Remote state backend (future)
pub struct RemoteStateBackend {
    client: Arc<dyn RemoteStateClient>,
    cache: Arc<StateCache>,
}
```

### 4.4 State TTL (Time-To-Live)

```rust
pub struct StateTtlConfig {
    /// TTL duration
    pub ttl: Duration,

    /// When to update TTL
    pub update_type: TtlUpdateType,

    /// Cleanup strategy
    pub cleanup_strategy: CleanupStrategy,
}

pub enum TtlUpdateType {
    /// Update TTL on create and write
    OnCreateAndWrite,
    /// Update TTL on read and write
    OnReadAndWrite,
}

pub enum CleanupStrategy {
    /// Clean up on read
    OnAccess,
    /// Background cleanup
    Background { interval: Duration },
    /// Incremental cleanup
    Incremental { entries_per_cleanup: usize },
}

/// State with TTL support
pub struct TtlState<T: StateValue> {
    state: ValueState<T>,
    ttl_config: StateTtlConfig,
    last_access: Arc<RwLock<HashMap<Vec<u8>, SystemTime>>>,
}
```

---

## Phase 5: Watermark System

### 5.1 Watermark Generation

```rust
pub trait WatermarkGenerator: Send + Sync {
    /// Extract timestamp from record
    fn extract_timestamp(&self, batch: &RecordBatch, row: usize) -> Result<SystemTime>;

    /// Generate watermark based on observed timestamps
    fn generate_watermark(&mut self, timestamp: SystemTime) -> Option<SystemTime>;

    /// Get current watermark
    fn current_watermark(&self) -> Option<SystemTime>;
}

/// Fixed delay watermark generator
pub struct FixedDelayWatermarkGenerator {
    max_delay: Duration,
    max_timestamp: Option<SystemTime>,
}

impl WatermarkGenerator for FixedDelayWatermarkGenerator {
    fn generate_watermark(&mut self, timestamp: SystemTime) -> Option<SystemTime> {
        self.max_timestamp = Some(match self.max_timestamp {
            Some(max) => max.max(timestamp),
            None => timestamp,
        });

        self.max_timestamp.map(|t| t - self.max_delay)
    }
}

/// Periodic watermark generator
pub struct PeriodicWatermarkGenerator {
    interval: Duration,
    max_delay: Duration,
    max_timestamp: Option<SystemTime>,
    last_emission: Option<SystemTime>,
}

/// Punctuated watermark generator
pub struct PunctuatedWatermarkGenerator {
    extractor: Box<dyn Fn(&RecordBatch, usize) -> Option<SystemTime>>,
}
```

### 5.2 Watermark Propagation

```rust
/// Watermark coordinator for multi-input operators
pub struct WatermarkCoordinator {
    /// Watermarks from each input
    input_watermarks: Vec<Option<SystemTime>>,

    /// Alignment strategy
    alignment: WatermarkAlignment,
}

pub enum WatermarkAlignment {
    /// Use minimum watermark
    MinWatermark,

    /// Use maximum watermark
    MaxWatermark,

    /// Wait for all inputs
    WaitForAll,
}

impl WatermarkCoordinator {
    /// Update watermark from input
    pub fn update(&mut self, input: usize, watermark: SystemTime);

    /// Get aligned watermark
    pub fn get_watermark(&self) -> Option<SystemTime>;
}

/// Attach watermark to batch metadata
pub fn attach_watermark(
    batch: RecordBatch,
    watermark: SystemTime,
) -> RecordBatch {
    let mut metadata = HashMap::new();
    metadata.insert("watermark".to_string(), watermark.to_string());

    // Create new schema with metadata
    let schema = batch.schema();
    let fields = schema.fields().to_vec();
    let schema_with_metadata = Arc::new(Schema::new_with_metadata(
        fields,
        metadata,
    ));

    // Return batch with new schema
    RecordBatch::try_new(schema_with_metadata, batch.columns().to_vec()).unwrap()
}

/// Extract watermark from batch metadata
pub fn extract_watermark(batch: &RecordBatch) -> Option<SystemTime> {
    batch.schema()
        .metadata()
        .get("watermark")
        .and_then(|w| w.parse().ok())
        .map(|nanos: u64| SystemTime::UNIX_EPOCH + Duration::from_nanos(nanos))
}
```

### 5.3 Late Data Handling

```rust
pub struct LateDataHandler {
    /// Allowed lateness after watermark
    allowed_lateness: Duration,

    /// Strategy for late data
    strategy: LateDataStrategy,

    /// Side output for late data
    side_output: Option<Arc<dyn StreamSink>>,
}

pub enum LateDataStrategy {
    /// Drop late data
    Drop,

    /// Process and update results
    Process,

    /// Send to side output
    SideOutput,
}

impl LateDataHandler {
    /// Check if data is late
    pub fn is_late(&self, timestamp: SystemTime, watermark: SystemTime) -> bool {
        timestamp < watermark - self.allowed_lateness
    }

    /// Handle late data
    pub async fn handle(&self, batch: RecordBatch) -> Result<HandleResult> {
        match self.strategy {
            LateDataStrategy::Drop => Ok(HandleResult::Dropped),
            LateDataStrategy::Process => Ok(HandleResult::Process(batch)),
            LateDataStrategy::SideOutput => {
                if let Some(sink) = &self.side_output {
                    sink.write(batch).await?;
                }
                Ok(HandleResult::SentToSideOutput)
            }
        }
    }
}
```

---

## Phase 6: Checkpointing

### 6.1 Checkpoint Coordinator

```rust
pub struct CheckpointCoordinator {
    /// Checkpoint storage
    storage: Arc<dyn CheckpointStorage>,

    /// Active checkpoints
    pending: Arc<RwLock<HashMap<CheckpointId, PendingCheckpoint>>>,

    /// Completed checkpoints
    completed: Arc<RwLock<Vec<CompletedCheckpoint>>>,

    /// Configuration
    config: CheckpointConfig,
}

impl CheckpointCoordinator {
    /// Trigger a new checkpoint
    pub async fn trigger_checkpoint(&self) -> Result<CheckpointId> {
        let id = CheckpointId::new();

        // Create pending checkpoint
        let pending = PendingCheckpoint {
            id,
            trigger_time: SystemTime::now(),
            barriers_sent: 0,
            barriers_received: 0,
            operator_states: HashMap::new(),
        };

        // Store pending
        self.pending.write().await.insert(id, pending);

        // Inject barriers into all sources
        self.inject_barriers(id).await?;

        Ok(id)
    }

    /// Acknowledge barrier from operator
    pub async fn acknowledge_barrier(
        &self,
        checkpoint_id: CheckpointId,
        operator_id: OperatorId,
        state: OperatorCheckpointState,
    ) -> Result<()> {
        // Update pending checkpoint
        // If all barriers acknowledged, complete checkpoint
    }

    /// Complete checkpoint
    async fn complete_checkpoint(&self, id: CheckpointId) -> Result<()> {
        // Get pending checkpoint
        // Save to storage
        // Move to completed
        // Notify all operators
    }
}

#[derive(Debug, Clone)]
pub struct CheckpointBarrier {
    pub id: CheckpointId,
    pub timestamp: SystemTime,
}

pub struct PendingCheckpoint {
    id: CheckpointId,
    trigger_time: SystemTime,
    barriers_sent: usize,
    barriers_received: usize,
    operator_states: HashMap<OperatorId, OperatorCheckpointState>,
}

pub struct CompletedCheckpoint {
    id: CheckpointId,
    timestamp: SystemTime,
    state_size: usize,
    location: String,
}
```

### 6.2 Checkpoint Storage

```rust
#[async_trait]
pub trait CheckpointStorage: Send + Sync {
    /// Save checkpoint
    async fn save(&self, checkpoint: &CheckpointData) -> Result<CheckpointHandle>;

    /// Load checkpoint
    async fn load(&self, handle: &CheckpointHandle) -> Result<CheckpointData>;

    /// List available checkpoints
    async fn list(&self) -> Result<Vec<CheckpointMetadata>>;

    /// Delete checkpoint
    async fn delete(&self, handle: &CheckpointHandle) -> Result<()>;
}

pub struct CheckpointData {
    pub id: CheckpointId,
    pub timestamp: SystemTime,
    pub operator_states: HashMap<OperatorId, Vec<u8>>,
    pub source_offsets: HashMap<SourceId, SourceOffset>,
}

/// File system checkpoint storage
pub struct FileSystemCheckpointStorage {
    base_path: PathBuf,
    format: CheckpointFormat,
}

pub enum CheckpointFormat {
    /// Apache Parquet format
    Parquet,
    /// Binary format
    Binary,
    /// JSON (for debugging)
    Json,
}

/// S3 checkpoint storage
pub struct S3CheckpointStorage {
    bucket: String,
    prefix: String,
    client: Arc<S3Client>,
}
```

### 6.3 Barrier Alignment

```rust
/// Barrier buffer for aligning barriers from multiple inputs
pub struct BarrierBuffer {
    /// Pending barriers from each input
    pending_barriers: HashMap<usize, CheckpointBarrier>,

    /// Buffered records while waiting for alignment
    buffered_records: HashMap<usize, Vec<RecordBatch>>,

    /// Alignment strategy
    strategy: AlignmentStrategy,
}

pub enum AlignmentStrategy {
    /// Strict alignment (exactly-once)
    Strict,

    /// Unaligned checkpoints (at-least-once)
    Unaligned,
}

impl BarrierBuffer {
    /// Process element from input
    pub fn process(
        &mut self,
        input: usize,
        element: StreamElement,
    ) -> Result<ProcessResult> {
        match element {
            StreamElement::Record(batch) => {
                if self.is_blocked(input) {
                    // Buffer record
                    self.buffered_records
                        .entry(input)
                        .or_insert_with(Vec::new)
                        .push(batch);
                    Ok(ProcessResult::Buffered)
                } else {
                    Ok(ProcessResult::Emit(batch))
                }
            }
            StreamElement::Barrier(barrier) => {
                // Store barrier
                self.pending_barriers.insert(input, barrier.clone());

                // Check if aligned
                if self.is_aligned() {
                    // Emit barrier and buffered records
                    let buffered = self.drain_buffered();
                    Ok(ProcessResult::BarrierAligned(barrier, buffered))
                } else {
                    Ok(ProcessResult::BarrierPending)
                }
            }
            StreamElement::Watermark(watermark) => {
                Ok(ProcessResult::Watermark(watermark))
            }
        }
    }

    fn is_blocked(&self, input: usize) -> bool {
        self.strategy == AlignmentStrategy::Strict
            && !self.pending_barriers.is_empty()
            && !self.pending_barriers.contains_key(&input)
    }

    fn is_aligned(&self) -> bool {
        // All inputs have barriers with same ID
    }
}
```

---

## Phase 7: Window Operations

### 7.1 Window Definitions

```rust
/// Time window
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TimeWindow {
    pub start: SystemTime,
    pub end: SystemTime,
}

impl TimeWindow {
    pub fn new(start: SystemTime, end: SystemTime) -> Self {
        Self { start, end }
    }

    pub fn contains(&self, timestamp: SystemTime) -> bool {
        timestamp >= self.start && timestamp < self.end
    }

    pub fn intersects(&self, other: &TimeWindow) -> bool {
        self.start < other.end && other.start < self.end
    }
}

/// Window assigner
pub trait WindowAssigner: Send + Sync {
    /// Assign windows to element
    fn assign_windows(&self, timestamp: SystemTime) -> Vec<TimeWindow>;

    /// Get default trigger
    fn get_default_trigger(&self) -> Box<dyn Trigger>;

    /// Is event time?
    fn is_event_time(&self) -> bool;
}

/// Tumbling window assigner
pub struct TumblingWindowAssigner {
    size: Duration,
    offset: Duration,
}

impl WindowAssigner for TumblingWindowAssigner {
    fn assign_windows(&self, timestamp: SystemTime) -> Vec<TimeWindow> {
        let timestamp_millis = timestamp
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let size_millis = self.size.as_millis() as u64;
        let offset_millis = self.offset.as_millis() as u64;

        let start_millis = (timestamp_millis - offset_millis) / size_millis * size_millis
            + offset_millis;

        let start = SystemTime::UNIX_EPOCH + Duration::from_millis(start_millis);
        let end = start + self.size;

        vec![TimeWindow::new(start, end)]
    }
}

/// Sliding window assigner
pub struct SlidingWindowAssigner {
    size: Duration,
    slide: Duration,
    offset: Duration,
}

impl WindowAssigner for SlidingWindowAssigner {
    fn assign_windows(&self, timestamp: SystemTime) -> Vec<TimeWindow> {
        // Assign multiple overlapping windows
    }
}

/// Session window assigner
pub struct SessionWindowAssigner {
    gap: Duration,
}

impl WindowAssigner for SessionWindowAssigner {
    fn assign_windows(&self, timestamp: SystemTime) -> Vec<TimeWindow> {
        // Dynamic windows based on activity
    }
}
```

### 7.2 Window State

```rust
/// Window state manager
pub struct WindowStateManager<K: StateKey> {
    /// Window states by key and window
    states: Arc<RwLock<HashMap<(K, TimeWindow), WindowState>>>,

    /// Window metadata
    metadata: Arc<RwLock<HashMap<TimeWindow, WindowMetadata>>>,

    /// State backend
    backend: Arc<dyn StateBackend>,
}

pub struct WindowState {
    /// Aggregate accumulators
    accumulators: Vec<Box<dyn Accumulator>>,

    /// Number of records
    count: usize,

    /// Last update time
    last_update: SystemTime,
}

pub struct WindowMetadata {
    /// Watermark when window was created
    created_watermark: Option<SystemTime>,

    /// Whether window has been triggered
    triggered: bool,

    /// Late data count
    late_count: usize,
}

impl<K: StateKey> WindowStateManager<K> {
    /// Add element to window
    pub async fn add(
        &self,
        key: K,
        window: TimeWindow,
        value: &RecordBatch,
    ) -> Result<()>;

    /// Get window result
    pub async fn get_result(
        &self,
        key: &K,
        window: &TimeWindow,
    ) -> Result<Option<RecordBatch>>;

    /// Clear window
    pub async fn clear(&self, key: &K, window: &TimeWindow) -> Result<()>;

    /// Fire window
    pub async fn fire(
        &self,
        key: &K,
        window: &TimeWindow,
    ) -> Result<Option<RecordBatch>>;
}
```

### 7.3 Window Triggers

```rust
/// Window trigger
pub trait Trigger: Send + Sync {
    /// Called for every element
    fn on_element(
        &mut self,
        timestamp: SystemTime,
        window: &TimeWindow,
    ) -> TriggerResult;

    /// Called when processing time timer fires
    fn on_processing_time(&mut self, time: SystemTime) -> TriggerResult;

    /// Called when event time timer fires
    fn on_event_time(&mut self, time: SystemTime) -> TriggerResult;

    /// Clear trigger state
    fn clear(&mut self);
}

pub enum TriggerResult {
    /// Continue without firing
    Continue,

    /// Fire window
    Fire,

    /// Fire and purge window state
    FireAndPurge,
}

/// Event time trigger
pub struct EventTimeTrigger;

impl Trigger for EventTimeTrigger {
    fn on_event_time(&mut self, time: SystemTime) -> TriggerResult {
        TriggerResult::Fire
    }
}

/// Processing time trigger
pub struct ProcessingTimeTrigger {
    interval: Duration,
    next_fire_time: Option<SystemTime>,
}

/// Count trigger
pub struct CountTrigger {
    max_count: usize,
    current_count: usize,
}

/// Composite trigger
pub struct CompositeTrigger {
    triggers: Vec<Box<dyn Trigger>>,
    strategy: CompositeStrategy,
}

pub enum CompositeStrategy {
    Any,  // Fire when any trigger fires
    All,  // Fire when all triggers fire
}
```

---

## Phase 8: Stream Sinks

### 8.1 Sink Abstraction

```rust
#[async_trait]
pub trait StreamSink: Send + Sync {
    /// Write batch to sink
    async fn write(&self, batch: RecordBatch) -> Result<()>;

    /// Commit for exactly-once
    async fn commit(&self, checkpoint_id: CheckpointId) -> Result<()>;

    /// Rollback on failure
    async fn rollback(&self, checkpoint_id: CheckpointId) -> Result<()>;

    /// Close sink
    async fn close(&self) -> Result<()>;

    /// Get sink metrics
    fn metrics(&self) -> SinkMetrics;
}

pub struct SinkMetrics {
    pub records_written: u64,
    pub bytes_written: u64,
    pub write_latency_ms: f64,
    pub last_error: Option<String>,
}
```

### 8.2 Kafka Sink

```rust
pub struct KafkaSink {
    producer: Arc<FutureProducer>,
    topic: String,
    key_extractor: Option<Box<dyn Fn(&RecordBatch, usize) -> Vec<u8>>>,
    serializer: Box<dyn MessageSerializer>,
    config: KafkaSinkConfig,
}

pub struct KafkaSinkConfig {
    pub brokers: Vec<String>,
    pub compression: CompressionType,
    pub batch_size: usize,
    pub linger_ms: u64,
    pub acks: RequiredAcks,
    pub idempotence: bool,
    pub transactional_id: Option<String>,
}

#[async_trait]
impl StreamSink for KafkaSink {
    async fn write(&self, batch: RecordBatch) -> Result<()> {
        // Serialize records
        // Extract keys if configured
        // Send to Kafka
        // Handle backpressure
    }

    async fn commit(&self, checkpoint_id: CheckpointId) -> Result<()> {
        // Commit Kafka transaction
    }
}
```

### 8.3 File Sink

```rust
pub struct FileSink {
    path: PathBuf,
    format: FileFormat,
    partitioner: Option<Box<dyn Partitioner>>,
    writer: Arc<Mutex<Box<dyn FileWriter>>>,
    config: FileSinkConfig,
}

pub struct FileSinkConfig {
    pub max_file_size: usize,
    pub roll_interval: Duration,
    pub compression: Option<CompressionType>,
    pub atomic_writes: bool,
}

pub trait Partitioner: Send + Sync {
    fn get_partition(&self, batch: &RecordBatch, row: usize) -> String;
}

pub struct TimePartitioner {
    pattern: String, // e.g., "year={}/month={}/day={}"
    time_column: usize,
}
```

### 8.4 Database Sink

```rust
pub struct DatabaseSink {
    connection_pool: Arc<dyn DatabaseConnectionPool>,
    table: String,
    batch_size: usize,
    insert_mode: InsertMode,
}

pub enum InsertMode {
    Append,
    Upsert { key_columns: Vec<String> },
    Replace,
}

#[async_trait]
impl StreamSink for DatabaseSink {
    async fn write(&self, batch: RecordBatch) -> Result<()> {
        // Convert to SQL statements
        // Execute in transaction
        // Handle conflicts based on mode
    }
}
```

---

## Phase 9: DfxFrame Streaming API

### 9.1 Streaming Extensions

```rust
impl DfxFrame {
    /// Add watermark to stream
    pub fn with_watermark(
        self,
        column: &str,
        max_delay: Duration,
    ) -> Result<Self> {
        let node = WatermarkNode {
            input: self.logical_plan,
            time_column: column.to_string(),
            max_delay,
            schema: self.schema.clone(),
        };

        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });

        Ok(Self {
            logical_plan: plan,
            ..self
        })
    }

    /// Key by columns for stateful operations
    pub fn key_by(self, keys: Vec<&str>) -> Result<Self> {
        let node = KeyByNode {
            input: self.logical_plan,
            keys: keys.into_iter().map(String::from).collect(),
            schema: self.schema.clone(),
        };

        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });

        Ok(Self {
            logical_plan: plan,
            ..self
        })
    }

    /// Tumbling window
    pub fn tumbling_window(
        self,
        time_column: &str,
        size: Duration,
    ) -> Result<Self> {
        self.window(
            time_column,
            WindowType::Tumbling { size },
        )
    }

    /// Sliding window
    pub fn sliding_window(
        self,
        time_column: &str,
        size: Duration,
        slide: Duration,
    ) -> Result<Self> {
        self.window(
            time_column,
            WindowType::Sliding { size, slide },
        )
    }

    /// Session window
    pub fn session_window(
        self,
        time_column: &str,
        gap: Duration,
    ) -> Result<Self> {
        self.window(
            time_column,
            WindowType::Session { gap },
        )
    }

    /// Generic window operation
    fn window(
        self,
        time_column: &str,
        window_type: WindowType,
    ) -> Result<Self> {
        let node = WindowAggregateNode {
            input: self.logical_plan,
            window: window_type,
            time_column: time_column.to_string(),
            group_expr: vec![],
            aggr_expr: vec![],
            schema: self.schema.clone(),
        };

        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });

        Ok(Self {
            logical_plan: plan,
            ..self
        })
    }

    /// Stream-stream join
    pub fn join_stream(
        self,
        right: DfxFrame,
        on: Vec<(&str, &str)>,
        join_type: JoinType,
    ) -> Result<Self> {
        let node = StreamJoinNode {
            left: self.logical_plan,
            right: right.logical_plan,
            on: on.into_iter()
                .map(|(l, r)| (l.to_string(), r.to_string()))
                .collect(),
            join_type,
            time_constraints: None,
            schema: self.schema.clone(), // TODO: Compute joined schema
        };

        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });

        Ok(Self {
            logical_plan: plan,
            ..self
        })
    }

    /// Pattern matching (CEP)
    pub fn match_pattern(self, pattern: Pattern) -> Result<Self> {
        let node = PatternMatchNode {
            input: self.logical_plan,
            pattern,
            within: None,
            schema: self.schema.clone(),
        };

        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });

        Ok(Self {
            logical_plan: plan,
            ..self
        })
    }

    /// Write to streaming sink
    pub async fn write_stream(
        self,
        sink: Arc<dyn StreamSink>,
    ) -> Result<StreamHandle> {
        // Add sink node to plan
        let node = StreamSinkNode {
            input: self.logical_plan,
            sink: SinkConfig::Custom(sink.clone()),
            mode: OutputMode::Append,
            schema: self.schema.clone(),
        };

        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });

        // Execute streaming plan
        let ctx = self.ctx.clone();
        let handle = ctx.execute_stream(plan).await?;

        Ok(handle)
    }
}
```

### 9.2 Pattern API

```rust
/// Pattern definition for complex event processing
pub struct Pattern {
    stages: Vec<PatternStage>,
    within: Option<Duration>,
}

pub struct PatternStage {
    name: String,
    condition: Expr,
    quantifier: Quantifier,
}

pub enum Quantifier {
    One,                    // Exactly one
    OneOrMore,             // At least one
    ZeroOrMore,            // Any number
    Times(usize),          // Exactly n times
    TimesRange(usize, usize), // Between n and m times
}

impl Pattern {
    pub fn begin(name: &str, condition: Expr) -> Self {
        Self {
            stages: vec![PatternStage {
                name: name.to_string(),
                condition,
                quantifier: Quantifier::One,
            }],
            within: None,
        }
    }

    pub fn then(mut self, name: &str, condition: Expr) -> Self {
        self.stages.push(PatternStage {
            name: name.to_string(),
            condition,
            quantifier: Quantifier::One,
        });
        self
    }

    pub fn within(mut self, duration: Duration) -> Self {
        self.within = Some(duration);
        self
    }
}
```

---

## Phase 10: Testing and Examples

### 10.1 Integration Tests

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_kafka_source() -> Result<()> {
        let engine = DfxEngine::streaming(StreamingConfig::default())?;

        // Register Kafka source
        let kafka = KafkaTableProvider::new(KafkaSourceConfig {
            brokers: vec!["localhost:9092".to_string()],
            topic: "test".to_string(),
            consumer_group: Some("test-group".to_string()),
            start_offset: StartOffset::Earliest,
            ..Default::default()
        });

        engine.register_table("events", Arc::new(kafka))?;

        // Query with streaming operations
        let stream = engine
            .table("events")
            .await?
            .with_watermark("timestamp", Duration::from_secs(5))?
            .key_by(vec!["user_id"])?
            .tumbling_window("timestamp", Duration::from_secs(60))?
            .aggregate(
                vec![col("user_id")],
                vec![count(col("*")).alias("count")],
            )?;

        // Verify plan
        assert!(matches!(
            stream.logical_plan,
            LogicalPlan::Extension(_)
        ));

        Ok(())
    }

    #[tokio::test]
    async fn test_watermark_generation() -> Result<()> {
        let mut generator = FixedDelayWatermarkGenerator {
            max_delay: Duration::from_secs(5),
            max_timestamp: None,
        };

        let t1 = SystemTime::now();
        let w1 = generator.generate_watermark(t1);
        assert!(w1.is_some());
        assert_eq!(w1.unwrap(), t1 - Duration::from_secs(5));

        let t2 = t1 + Duration::from_secs(10);
        let w2 = generator.generate_watermark(t2);
        assert_eq!(w2.unwrap(), t2 - Duration::from_secs(5));

        Ok(())
    }

    #[tokio::test]
    async fn test_window_assignment() -> Result<()> {
        let assigner = TumblingWindowAssigner {
            size: Duration::from_secs(60),
            offset: Duration::ZERO,
        };

        let timestamp = SystemTime::UNIX_EPOCH + Duration::from_secs(125);
        let windows = assigner.assign_windows(timestamp);

        assert_eq!(windows.len(), 1);
        assert_eq!(
            windows[0].start,
            SystemTime::UNIX_EPOCH + Duration::from_secs(120)
        );
        assert_eq!(
            windows[0].end,
            SystemTime::UNIX_EPOCH + Duration::from_secs(180)
        );

        Ok(())
    }
}
```

### 10.2 Example Applications

```rust
/// Example: Real-time clickstream analytics
async fn clickstream_analytics() -> Result<()> {
    let engine = DfxEngine::streaming(StreamingConfig {
        trigger: Trigger::ProcessingTime(Duration::from_secs(10)),
        checkpoint: CheckpointConfig {
            enabled: true,
            interval: Duration::from_secs(60),
            storage: CheckpointStorage::FileSystem {
                path: PathBuf::from("/tmp/checkpoints"),
            },
            mode: CheckpointMode::ExactlyOnce,
        },
        ..Default::default()
    })?;

    // Register Kafka source
    engine.register_table("clicks", Arc::new(
        KafkaTableProvider::new(/* config */)
    ))?;

    // Sessionization
    let sessions = engine
        .table("clicks")
        .await?
        .with_watermark("timestamp", Duration::from_secs(30))?
        .key_by(vec!["user_id"])?
        .session_window("timestamp", Duration::from_mins(30))?
        .aggregate(
            vec![col("user_id")],
            vec![
                min(col("timestamp")).alias("session_start"),
                max(col("timestamp")).alias("session_end"),
                count(col("*")).alias("page_views"),
                count_distinct(col("page_id")).alias("unique_pages"),
            ],
        )?;

    // Write to sink
    sessions.write_stream(Arc::new(
        KafkaSink::new(/* config */)
    )).await?;

    Ok(())
}

/// Example: Fraud detection with pattern matching
async fn fraud_detection() -> Result<()> {
    let engine = DfxEngine::streaming(/* config */)?;

    // Register transaction stream
    engine.register_table("transactions", Arc::new(
        KafkaTableProvider::new(/* config */)
    ))?;

    // Define fraud pattern
    let fraud_pattern = Pattern::begin(
        "large_transaction",
        col("amount").gt(lit(1000)),
    )
        .then(
            "small_transaction",
            col("amount").lt(lit(10)),
        )
        .then(
            "foreign_transaction",
            col("country").neq(col("user_country")),
        )
        .within(Duration::from_mins(10));

    // Detect pattern
    let alerts = engine
        .table("transactions")
        .await?
        .key_by(vec!["user_id"])?
        .match_pattern(fraud_pattern)?;

    // Send alerts
    alerts.write_stream(Arc::new(
        AlertSink::new(/* config */)
    )).await?;

    Ok(())
}

/// Example: Real-time ETL with CDC
async fn realtime_etl() -> Result<()> {
    let engine = DfxEngine::streaming(/* config */)?;

    // Register CDC stream from database
    engine.register_table("cdc_events", Arc::new(
        DebeziumTableProvider::new(/* config */)
    ))?;

    // Process CDC events
    let processed = engine
        .table("cdc_events")
        .await?
        .filter(col("op").eq(lit("u")).or(col("op").eq(lit("i"))))?  // Updates and inserts
        .select(vec![
            col("after.id").alias("id"),
            col("after.name").alias("name"),
            col("after.email").alias("email"),
            col("ts_ms").alias("updated_at"),
        ])?;

    // Write to data lake
    processed.write_stream(Arc::new(
        ParquetSink::new(/* config */)
    )).await?;

    Ok(())
}
```

---

## Implementation Timeline

### Month 1: Foundation

- [ ] Core streaming types and configuration
- [ ] Basic KafkaTableProvider
- [ ] Streaming ExecutionPlan framework
- [ ] Simple watermark generation

### Month 2: Operators

- [ ] KeyBy operator
- [ ] Tumbling window operator
- [ ] Basic state management (in-memory)
- [ ] Extension planner integration

### Month 3: State & Checkpointing

- [ ] RocksDB state backend
- [ ] Checkpoint coordinator
- [ ] Barrier alignment
- [ ] Recovery mechanism

### Month 4: Advanced Features

- [ ] Sliding and session windows
- [ ] Stream-stream joins
- [ ] Pattern matching
- [ ] Exactly-once semantics

### Month 5: Production Features

- [ ] Multiple sources (Kinesis, etc.)
- [ ] Multiple sinks (Database, S3, etc.)
- [ ] Monitoring and metrics
- [ ] Performance optimization

### Month 6: Polish & Testing

- [ ] Comprehensive testing
- [ ] Documentation
- [ ] Example applications
- [ ] Benchmarking

## Success Metrics

1. **Functional**: Support core streaming operations (windowing, state, checkpointing)
2. **Performance**: Process 100K+ events/second per core
3. **Reliability**: Exactly-once processing with < 1 second recovery time
4. **Latency**: Sub-second end-to-end latency for simple queries
5. **State**: Support GB+ state with RocksDB backend

## Risks and Mitigations

| Risk                              | Impact | Mitigation                                       |
|-----------------------------------|--------|--------------------------------------------------|
| DataFusion integration complexity | High   | Start with minimal integration, extend gradually |
| State management performance      | High   | Use RocksDB, implement incremental checkpoints   |
| Watermark alignment issues        | Medium | Implement configurable strategies                |
| Memory pressure from buffering    | High   | Implement backpressure and spilling              |
| Checkpoint coordination overhead  | Medium | Async checkpoints, tunable intervals             |

## Conclusion

This plan provides a comprehensive roadmap for implementing streaming support in DFX. By leveraging DataFusion's
`TableProvider` and `ExecutionPlan` abstractions, we maintain architectural consistency while adding powerful streaming
capabilities. The phased approach allows for incremental development and testing, reducing risk and enabling early
validation of the design.