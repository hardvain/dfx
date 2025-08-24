# ADR-0004: Streaming Implementation Architecture

## Status

Proposed

## Context

DataFusion provides excellent batch processing capabilities with some streaming primitives (ExecutionMode::Unbounded,
StreamTableExec, SymmetricHashJoinExec), but lacks critical features required for production streaming systems:

- **No watermark support** for event-time processing
- **No state management** or checkpointing
- **No keyed stream guarantees** (same key to same operator)
- **No window operators** (tumbling, sliding, session)
- **No late data handling** mechanisms
- **No fault tolerance** or recovery

Other systems like Apache Flink provide these features but are JVM-based and heavyweight. Arroyo built streaming on
DataFusion but only exposes SQL API. We need a Rust-native solution that provides both programmatic (DfxFrame) and SQL
APIs while leveraging DataFusion's strengths.

## Decision

Build a **stateful streaming layer on top of DataFusion** that:

1. Uses DataFusion's existing components where possible
2. Extends with custom operators for missing functionality
3. Maintains full compatibility with DataFusion's batch processing
4. Provides both SQL and programmatic APIs

## Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                    User APIs                            │
├─────────────────────────┬───────────────────────────────┤
│     DfxFrame API        │        SQL API                │
├─────────────────────────┴───────────────────────────────┤
│                 Query Planning Layer                     │
│  ┌──────────────────────────────────────────────────┐  │
│  │  Logical Plans    →    Physical Plans            │  │
│  │  (with streaming extensions)                     │  │
│  └──────────────────────────────────────────────────┘  │
├──────────────────────────────────────────────────────────┤
│              Streaming Execution Layer                   │
│  ┌────────────────────────────────────────────────┐    │
│  │  Custom Operators  │  State Management         │    │
│  │  • Windows         │  • Checkpointing          │    │
│  │  • Watermarks      │  • State Backends         │    │
│  │  • Keyed Streams   │  • Recovery               │    │
│  └────────────────────────────────────────────────┘    │
├──────────────────────────────────────────────────────────┤
│                DataFusion Core                          │
│  • ExecutionPlan      • Arrow Integration              │
│  • SQL Parser         • Physical Expressions           │
│  • Optimizers         • Existing Operators             │
└──────────────────────────────────────────────────────────┘
```

## Detailed Design

### 1. Core Streaming Abstractions

#### 1.1 Streaming Traits

```rust
pub trait StreamingOperator: ExecutionPlan {
    /// Indicates this operator processes unbounded data
    fn execution_mode(&self) -> ExecutionMode;

    /// Get current watermark
    fn current_watermark(&self) -> Option<i64>;

    /// Update watermark (called by upstream)
    fn update_watermark(&mut self, watermark: i64) -> Result<()>;

    /// Strategy for handling late data
    fn late_data_strategy(&self) -> LateDataStrategy;
}

pub trait StatefulOperator: StreamingOperator {
    /// State key type
    type Key: Hash + Eq + Send + Sync;

    /// State value type  
    type State: Serialize + DeserializeOwned;

    /// Access operator state
    fn state(&self) -> Arc<dyn StateStore<Self::Key, Self::State>>;

    /// Create checkpoint of current state
    fn checkpoint(&self) -> Result<CheckpointData>;

    /// Restore from checkpoint
    fn restore(&mut self, checkpoint: CheckpointData) -> Result<()>;

    /// Cleanup old state (for windowed operations)
    fn cleanup_state(&mut self, watermark: i64) -> Result<()>;
}

pub enum LateDataStrategy {
    Drop,
    Redirect(Arc<dyn ExecutionPlan>), // Side output
    AllowWithMaxLateness(Duration),
}
```

#### 1.2 Stream Properties

```rust
pub struct StreamProperties {
    /// Partitioning scheme
    pub partitioning: StreamPartitioning,

    /// Watermark configuration
    pub watermark_config: Option<WatermarkConfig>,

    /// Ordering guarantees
    pub ordering: StreamOrdering,

    /// Parallelism hint
    pub parallelism: Option<usize>,
}

pub enum StreamPartitioning {
    /// No specific partitioning
    RoundRobin,

    /// Hash partitioned by key expressions
    Hash {
        exprs: Vec<Arc<dyn PhysicalExpr>>,
        num_partitions: usize,
    },

    /// Range partitioned
    Range {
        exprs: Vec<Arc<dyn PhysicalExpr>>,
        ranges: Vec<ScalarValue>,
    },

    /// Custom partitioner
    Custom(Arc<dyn Partitioner>),
}

pub struct WatermarkConfig {
    /// Column containing event timestamps
    pub timestamp_column: String,

    /// Watermark generation strategy
    pub strategy: WatermarkStrategy,

    /// How often to emit watermarks
    pub emit_interval: Duration,
}

pub enum WatermarkStrategy {
    /// Fixed delay behind max timestamp
    BoundedOutOfOrderness(Duration),

    /// Monotonically increasing timestamps
    Monotonic,

    /// Custom watermark generator
    Custom(Arc<dyn WatermarkGenerator>),
}
```

### 2. State Management System

#### 2.1 State Store Abstraction

```rust
pub trait StateStore<K, V>: Send + Sync {
    /// Get value for key
    async fn get(&self, key: &K) -> Result<Option<V>>;

    /// Set value for key
    async fn put(&self, key: K, value: V) -> Result<()>;

    /// Delete key
    async fn delete(&self, key: &K) -> Result<()>;

    /// Iterate over all entries
    fn iter(&self) -> Box<dyn Iterator<Item=(K, V)> + '_>;

    /// Iterate over key range
    fn range(&self, range: impl RangeBounds<K>) -> Box<dyn Iterator<Item=(K, V)> + '_>;

    /// Clear all state
    async fn clear(&self) -> Result<()>;
}

pub trait StateBackend: Send + Sync {
    /// Create a new state store
    fn create_store<K, V>(&self, name: &str) -> Arc<dyn StateStore<K, V>>
    where
        K: Hash + Eq + Send + Sync + 'static,
        V: Serialize + DeserializeOwned + Send + Sync + 'static;

    /// Create checkpoint of all stores
    async fn checkpoint(&self) -> Result<CheckpointHandle>;

    /// Restore from checkpoint
    async fn restore(&self, handle: CheckpointHandle) -> Result<()>;

    /// Cleanup old checkpoints
    async fn cleanup(&self, keep_recent: usize) -> Result<()>;
}

/// Different state backend implementations
pub struct InMemoryBackend {
    stores: Arc<RwLock<HashMap<String, Arc<dyn Any + Send + Sync>>>>,
}

pub struct RocksDBBackend {
    db: Arc<rocksdb::DB>,
    cf_handles: Arc<RwLock<HashMap<String, ColumnFamily>>>,
}

pub struct TieredBackend {
    /// Hot data in memory
    memory_cache: Arc<InMemoryBackend>,

    /// Cold data on disk
    disk_backend: Arc<RocksDBBackend>,

    /// Cache eviction policy
    eviction_policy: EvictionPolicy,
}
```

#### 2.2 State Types

```rust
/// Different types of state for operators
pub enum StateType {
    /// Simple key-value state
    Value(ValueState),

    /// List of values per key
    List(ListState),

    /// Map of values per key
    Map(MapState),

    /// Aggregating state with merge function
    Aggregating(AggregatingState),

    /// State with TTL
    Ttl(TtlState),
}

pub struct ValueState<K, V> {
    store: Arc<dyn StateStore<K, V>>,
    namespace: String,
}

pub struct ListState<K, V> {
    store: Arc<dyn StateStore<K, Vec<V>>>,
    namespace: String,
}

pub struct TtlState<K, V> {
    store: Arc<dyn StateStore<K, (V, i64)>>, // Value with expiry timestamp
    ttl: Duration,
}
```

### 3. Window Operations

#### 3.1 Window Definitions

```rust
pub enum WindowType {
    /// Fixed-size, non-overlapping windows
    Tumbling {
        size: Duration,
        offset: Option<Duration>,
    },

    /// Fixed-size, overlapping windows
    Sliding {
        size: Duration,
        slide: Duration,
        offset: Option<Duration>,
    },

    /// Dynamic windows based on activity gaps
    Session {
        gap: Duration,
    },

    /// Count-based windows
    Count {
        size: usize,
        slide: Option<usize>,
    },

    /// Custom window assigner
    Custom(Arc<dyn WindowAssigner>),
}

pub trait WindowAssigner: Send + Sync {
    /// Assign element to windows
    fn assign_windows(&self, element: &RecordBatch, timestamp: i64) -> Vec<Window>;

    /// Merge overlapping windows (for session windows)
    fn merge_windows(&self, windows: Vec<Window>) -> Vec<Window>;

    /// Check if window is ready to emit
    fn is_window_closed(&self, window: &Window, watermark: i64) -> bool;
}

pub struct Window {
    pub start: i64,
    pub end: i64,
    pub max_timestamp: i64,
}
```

#### 3.2 Window Operators

```rust
pub struct WindowedAggregateExec {
    /// Input execution plan
    input: Arc<dyn ExecutionPlan>,

    /// Window specification
    window: WindowType,

    /// Grouping expressions
    group_expr: Vec<Arc<dyn PhysicalExpr>>,

    /// Aggregate expressions
    aggr_expr: Vec<Arc<dyn AggregateExpr>>,

    /// Timestamp column for windowing
    time_column: String,

    /// Window state keyed by (group_key, window)
    state: Arc<dyn StateStore<(Vec<ScalarValue>, Window), AggregateState>>,

    /// Watermark tracking
    watermark: Arc<AtomicI64>,

    /// Trigger for window emission
    trigger: WindowTrigger,

    /// What to do with late data
    late_data_strategy: LateDataStrategy,
}

pub enum WindowTrigger {
    /// Emit when watermark passes window end
    OnWatermark,

    /// Emit on watermark and periodically
    OnWatermarkAndPeriodic(Duration),

    /// Emit on every element (continuous refinement)
    OnElement,

    /// Custom trigger logic
    Custom(Arc<dyn Trigger>),
}

pub struct WindowedJoinExec {
    /// Left input
    left: Arc<dyn ExecutionPlan>,

    /// Right input  
    right: Arc<dyn ExecutionPlan>,

    /// Join type
    join_type: JoinType,

    /// Join keys
    on: Vec<(Column, Column)>,

    /// Window specification for join
    window: JoinWindow,

    /// State for buffering
    left_buffer: Arc<dyn StateStore<Vec<ScalarValue>, Vec<RecordBatch>>>,
    right_buffer: Arc<dyn StateStore<Vec<ScalarValue>, Vec<RecordBatch>>>,
}

pub enum JoinWindow {
    /// Join within same tumbling window
    Tumbling(Duration),

    /// Join with time bounds
    Interval {
        lower_bound: Duration,
        upper_bound: Duration,
    },
}
```

### 4. Keyed Stream Processing

#### 4.1 Keyed Partitioning

```rust
pub struct KeyedRepartitionExec {
    /// Input plan
    input: Arc<dyn ExecutionPlan>,

    /// Key expressions for partitioning
    key_expr: Vec<Arc<dyn PhysicalExpr>>,

    /// Target number of partitions
    num_partitions: usize,

    /// Partitioning strategy
    strategy: PartitionStrategy,

    /// Whether to preserve ordering
    preserve_order: bool,
}

pub enum PartitionStrategy {
    /// Hash partitioning (default)
    Hash,

    /// Range partitioning with boundaries
    Range(Vec<ScalarValue>),

    /// Custom partitioner
    Custom(Arc<dyn Partitioner>),
}

pub trait Partitioner: Send + Sync {
    /// Compute partition for given key
    fn partition(&self, key: &[ScalarValue], num_partitions: usize) -> usize;

    /// Rebalance partitions (for dynamic scaling)
    fn rebalance(&self, old_partitions: usize, new_partitions: usize) -> PartitionMapping;
}
```

#### 4.2 Keyed State Operations

```rust
pub struct KeyedStateExec {
    /// Input plan
    input: Arc<dyn ExecutionPlan>,

    /// Key expressions
    key_expr: Vec<Arc<dyn PhysicalExpr>>,

    /// State update function
    update_fn: Arc<dyn StateUpdateFunction>,

    /// State store
    state: Arc<dyn StateStore<Vec<ScalarValue>, Vec<u8>>>,

    /// Output mode
    output_mode: OutputMode,
}

pub enum OutputMode {
    /// Output only new/changed records
    Append,

    /// Output all records after update
    Update,

    /// Output complete result set
    Complete,
}

pub trait StateUpdateFunction: Send + Sync {
    /// Update state based on input
    fn update(&self,
              key: &[ScalarValue],
              input: &RecordBatch,
              state: Option<&[u8]>) -> Result<(Vec<u8>, Option<RecordBatch>)>;
}
```

### 5. Stream Sources and Sinks

#### 5.1 Stream Sources

```rust
pub trait StreamSource: Send + Sync {
    /// Schema of the stream
    fn schema(&self) -> SchemaRef;

    /// Create execution plan for this source
    fn scan(&self, projection: Option<&Vec<usize>>) -> Result<Arc<dyn ExecutionPlan>>;

    /// Watermark configuration
    fn watermark_config(&self) -> Option<WatermarkConfig>;
}

pub struct KafkaStreamSource {
    /// Kafka configuration
    config: KafkaConfig,

    /// Topics to consume
    topics: Vec<String>,

    /// Message format
    format: MessageFormat,

    /// Schema
    schema: SchemaRef,

    /// Watermark extraction
    watermark_extractor: Option<Arc<dyn WatermarkExtractor>>,

    /// Offset management for exactly-once
    offset_manager: Arc<OffsetManager>,
}

pub struct KinesisStreamSource {
    /// Kinesis configuration
    config: KinesisConfig,

    /// Stream names
    streams: Vec<String>,

    /// Shard iterator type
    iterator_type: ShardIteratorType,

    /// Format and schema
    format: MessageFormat,
    schema: SchemaRef,
}

pub enum MessageFormat {
    Json,
    Avro { schema_registry: String },
    Protobuf { descriptor: Vec<u8> },
    Csv { delimiter: u8 },
    Raw,
}
```

#### 5.2 Stream Sinks

```rust
pub trait StreamSink: Send + Sync {
    /// Write batch to sink
    async fn write(&self, batch: RecordBatch) -> Result<()>;

    /// Commit for exactly-once semantics
    async fn commit(&self, checkpoint_id: CheckpointId) -> Result<()>;

    /// Rollback on failure
    async fn rollback(&self, checkpoint_id: CheckpointId) -> Result<()>;
}

pub struct KafkaStreamSink {
    /// Kafka producer configuration
    config: KafkaProducerConfig,

    /// Target topic
    topic: String,

    /// Key extraction
    key_expr: Option<Arc<dyn PhysicalExpr>>,

    /// Partitioning strategy
    partitioner: Arc<dyn KafkaPartitioner>,

    /// Transaction support for exactly-once
    transactional: bool,
}
```

### 6. Watermark System

#### 6.1 Watermark Generation

```rust
pub trait WatermarkGenerator: Send + Sync {
    /// Extract timestamp from record
    fn extract_timestamp(&self, record: &RecordBatch, row: usize) -> Result<i64>;

    /// Generate watermark based on observed timestamps
    fn generate_watermark(&mut self, timestamp: i64) -> Option<i64>;

    /// Get current watermark
    fn current_watermark(&self) -> Option<i64>;
}

pub struct BoundedOutOfOrdernessGenerator {
    /// Maximum out-of-orderness allowed
    max_out_of_orderness: Duration,

    /// Maximum timestamp seen so far
    max_timestamp: i64,

    /// Current watermark
    current_watermark: Option<i64>,
}

pub struct PeriodicWatermarkGenerator {
    /// Underlying generator
    generator: Box<dyn WatermarkGenerator>,

    /// Emission interval
    interval: Duration,

    /// Last emission time
    last_emission: Instant,
}
```

#### 6.2 Watermark Propagation

```rust
pub struct WatermarkPropagator {
    /// Input watermarks from upstream operators
    input_watermarks: Vec<Arc<AtomicI64>>,

    /// Output watermark
    output_watermark: Arc<AtomicI64>,

    /// Propagation strategy
    strategy: PropagationStrategy,
}

pub enum PropagationStrategy {
    /// Use minimum of all input watermarks
    MinWatermark,

    /// Use maximum of all input watermarks
    MaxWatermark,

    /// Custom logic
    Custom(Arc<dyn Fn(&[i64]) -> i64 + Send + Sync>),
}
```

### 7. Checkpointing and Recovery

#### 7.1 Checkpoint Coordination

```rust
pub struct CheckpointCoordinator {
    /// All stateful operators in the pipeline
    operators: Vec<Arc<dyn StatefulOperator>>,

    /// Checkpoint storage backend
    storage: Arc<dyn CheckpointStorage>,

    /// Checkpoint configuration
    config: CheckpointConfig,

    /// Active checkpoints
    pending_checkpoints: Arc<RwLock<HashMap<CheckpointId, CheckpointState>>>,

    /// Completed checkpoints
    completed_checkpoints: Arc<RwLock<VecDeque<CompletedCheckpoint>>>,
}

pub struct CheckpointConfig {
    /// Checkpointing interval
    pub interval: Duration,

    /// Minimum pause between checkpoints
    pub min_pause: Duration,

    /// Checkpoint timeout
    pub timeout: Duration,

    /// Maximum concurrent checkpoints
    pub max_concurrent: usize,

    /// Checkpointing mode
    pub mode: CheckpointingMode,
}

pub enum CheckpointingMode {
    /// Exactly-once with barriers
    ExactlyOnce,

    /// At-least-once without barriers
    AtLeastOnce,
}

pub trait CheckpointStorage: Send + Sync {
    /// Save checkpoint data
    async fn save(&self, id: CheckpointId, data: CheckpointData) -> Result<()>;

    /// Load checkpoint data
    async fn load(&self, id: CheckpointId) -> Result<CheckpointData>;

    /// List available checkpoints
    async fn list(&self) -> Result<Vec<CheckpointId>>;

    /// Delete old checkpoints
    async fn cleanup(&self, keep_recent: usize) -> Result<()>;
}
```

#### 7.2 Checkpoint Barriers

```rust
pub struct CheckpointBarrier {
    /// Checkpoint identifier
    pub id: CheckpointId,

    /// Timestamp when checkpoint was triggered
    pub timestamp: i64,

    /// Checkpoint options
    pub options: CheckpointOptions,
}

pub struct BarrierBuffer {
    /// Pending barriers from each input channel
    pending_barriers: HashMap<usize, CheckpointBarrier>,

    /// Buffered records while waiting for barriers
    buffered_records: HashMap<usize, Vec<RecordBatch>>,

    /// Number of input channels
    num_inputs: usize,
}

impl BarrierBuffer {
    /// Process incoming element (record or barrier)
    pub fn process(&mut self, input: usize, element: StreamElement) -> Result<BufferResult>;
}

pub enum StreamElement {
    Record(RecordBatch),
    Barrier(CheckpointBarrier),
    Watermark(i64),
}

pub enum BufferResult {
    /// Normal record, pass through
    Record(RecordBatch),

    /// All barriers aligned, trigger checkpoint
    BarrierAligned(CheckpointBarrier),

    /// Buffer this record
    Buffered,
}
```

### 8. Query Planning Extensions

#### 8.1 Logical Plan Extensions

```rust
/// Custom logical plan nodes for streaming
pub enum StreamingLogicalPlan {
    /// Streaming source
    StreamScan(StreamScanNode),

    /// Windowed aggregation
    WindowAggregate(WindowAggregateNode),

    /// Stream-stream join
    StreamJoin(StreamJoinNode),

    /// Temporal table join
    TemporalJoin(TemporalJoinNode),

    /// CEP pattern matching
    Match(MatchNode),

    /// Deduplication
    Deduplicate(DeduplicateNode),
}

pub struct StreamScanNode {
    pub source: Arc<dyn StreamSource>,
    pub projection: Option<Vec<usize>>,
    pub filters: Vec<Expr>,
    pub watermark_column: Option<String>,
}

pub struct WindowAggregateNode {
    pub input: Arc<LogicalPlan>,
    pub window: WindowType,
    pub group_expr: Vec<Expr>,
    pub aggr_expr: Vec<Expr>,
    pub having: Option<Expr>,
}

impl UserDefinedLogicalNodeCore for StreamingLogicalPlan {
    fn as_any(&self) -> &dyn Any;
    fn name(&self) -> &str;
    fn inputs(&self) -> Vec<&LogicalPlan>;
    fn schema(&self) -> &DFSchemaRef;
    fn expressions(&self) -> Vec<Expr>;
    fn prevent_predicate_push_down_columns(&self) -> HashSet<String>;
}
```

#### 8.2 Physical Planning

```rust
pub struct StreamingPhysicalPlanner;

impl StreamingPhysicalPlanner {
    /// Convert streaming logical plan to physical plan
    pub async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match logical_plan {
            LogicalPlan::Extension(ext) if ext.node.as_any().is::<StreamingLogicalPlan>() => {
                self.plan_streaming_node(ext.node.as_any().downcast_ref().unwrap(), session_state).await
            }
            _ => {
                // Delegate to default planner
                session_state.create_physical_plan(logical_plan).await
            }
        }
    }

    async fn plan_streaming_node(
        &self,
        node: &StreamingLogicalPlan,
        session_state: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>>;
}
```

#### 8.3 Optimization Rules

```rust
pub struct StreamingOptimizer {
    rules: Vec<Arc<dyn StreamingOptimizerRule>>,
}

pub trait StreamingOptimizerRule: Send + Sync {
    /// Optimize streaming logical plan
    fn optimize(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>>;

    /// Rule name
    fn name(&self) -> &str;
}

/// Push filters before window operations
pub struct FilterPushDownRule;

/// Detect and optimize keyed operations
pub struct KeyedOperationRule;

/// Insert repartition for stateful operations
pub struct RepartitionInsertionRule;

/// Optimize window merging for session windows
pub struct WindowMergeRule;

/// Watermark propagation optimization
pub struct WatermarkPropagationRule;
```

### 9. SQL Extensions

#### 9.1 Streaming SQL Syntax

```sql
-- Tumbling window
SELECT user_id,
       TUMBLE_START(event_time, INTERVAL '1 minute') as window_start,
       TUMBLE_END(event_time, INTERVAL '1 minute')   as window_end,
       COUNT(*)                                      as event_count
FROM events
GROUP BY user_id,
         TUMBLE(event_time, INTERVAL '1 minute');

-- Sliding window
SELECT product_id,
       HOP_START(order_time, INTERVAL '1 minute', INTERVAL '5 minutes') as window_start,
       SUM(amount)                                                      as total_amount
FROM orders
GROUP BY product_id,
         HOP(order_time, INTERVAL '1 minute', INTERVAL '5 minutes');

-- Session window
SELECT session_id,
       SESSION_START(click_time, INTERVAL '30 minutes') as session_start,
       SESSION_END(click_time, INTERVAL '30 minutes')   as session_end,
       COUNT(*)                                         as click_count
FROM clickstream
GROUP BY session_id,
    SESSION (click_time, INTERVAL '30 minutes');

-- Stream-stream join
SELECT *
FROM orders o
         INNER JOIN payments p
                    ON o.order_id = p.order_id
                        AND p.payment_time BETWEEN o.order_time AND o.order_time + INTERVAL '10 minutes';

-- Pattern matching (CEP)
SELECT *
FROM events MATCH_RECOGNIZE (
                             PARTITION BY user_id
    ORDER BY event_time
    MEASURES
        A.event_time as start_time,
    C.event_time as end_time
    PATTERN (A B+ C)
    DEFINE
        A AS A.event_type = 'login',
                             B AS B.event_type = 'browse',
                             C AS C.event_type = 'purchase'
    );
```

#### 9.2 SQL Parser Extensions

```rust
pub struct StreamingSqlParser {
    base_parser: DFParser,
}

impl StreamingSqlParser {
    pub fn parse_sql(&self, sql: &str) -> Result<Vec<Statement>> {
        // Parse standard SQL first
        let statements = self.base_parser.parse_sql(sql)?;

        // Transform streaming constructs
        statements.into_iter()
            .map(|stmt| self.transform_statement(stmt))
            .collect()
    }

    fn transform_statement(&self, stmt: Statement) -> Result<Statement> {
        // Detect and transform:
        // - TUMBLE/HOP/SESSION functions
        // - MATCH_RECOGNIZE clauses
        // - Temporal join conditions
        // - Watermark definitions
    }
}
```

### 10. DfxFrame API

#### 10.1 Stream Creation

```rust
impl DfxFrame {
    /// Create stream from Kafka
    pub fn from_kafka(config: KafkaConfig) -> Result<Self> {
        let source = Arc::new(KafkaStreamSource::new(config));
        let logical_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(StreamingLogicalPlan::StreamScan(StreamScanNode {
                source,
                projection: None,
                filters: vec![],
                watermark_column: None,
            }))
        });
        Ok(Self { plan: logical_plan, is_streaming: true })
    }

    /// Create stream from Kinesis
    pub fn from_kinesis(config: KinesisConfig) -> Result<Self>;

    /// Create stream from socket
    pub fn from_socket(addr: SocketAddr, format: MessageFormat) -> Result<Self>;

    /// Convert batch DataFrame to stream
    pub fn to_stream(self) -> Result<Self>;
}
```

#### 10.2 Stream Operations

```rust
impl DfxFrame {
    /// Define watermark
    pub fn with_watermark(self, column: &str, max_delay: Duration) -> Result<Self> {
        // Add watermark configuration to plan
    }

    /// Key by columns
    pub fn key_by(self, columns: Vec<&str>) -> Result<Self> {
        // Add keyed repartitioning to plan
    }

    /// Window operations
    pub fn tumble_window(self, time_column: &str, size: Duration) -> Result<Self> {
        // Add tumbling window to plan
    }

    pub fn sliding_window(self, time_column: &str, size: Duration, slide: Duration) -> Result<Self> {
        // Add sliding window to plan
    }

    pub fn session_window(self, time_column: &str, gap: Duration) -> Result<Self> {
        // Add session window to plan
    }

    /// Stateful operations
    pub fn map_with_state<F>(self, f: F) -> Result<Self>
    where
        F: Fn(RecordBatch, &mut dyn StateStore<Vec<u8>, Vec<u8>>) -> Result<RecordBatch>;

    pub fn flat_map_with_state<F>(self, f: F) -> Result<Self>
    where
        F: Fn(RecordBatch, &mut dyn StateStore<Vec<u8>, Vec<u8>>) -> Result<Vec<RecordBatch>>;

    /// Joins
    pub fn join_stream(self, other: DfxFrame, on: Vec<(&str, &str)>, how: JoinType) -> Result<Self> {
        // Stream-stream join
    }

    pub fn join_table(self, table: DfxFrame, on: Vec<(&str, &str)>, how: JoinType) -> Result<Self> {
        // Stream-table join (enrichment)
    }

    /// Pattern matching
    pub fn match_pattern(self, pattern: Pattern) -> Result<Self> {
        // CEP pattern matching
    }

    /// Deduplication
    pub fn deduplicate(self, keys: Vec<&str>, keep: KeepStrategy) -> Result<Self> {
        // Remove duplicates based on keys
    }
}
```

#### 10.3 Execution Control

```rust
impl DfxFrame {
    /// Start streaming execution
    pub async fn start_stream(self, config: StreamConfig) -> Result<StreamHandle> {
        // Create physical plan
        let physical_plan = self.create_physical_plan().await?;

        // Setup checkpointing
        let coordinator = CheckpointCoordinator::new(config.checkpoint);

        // Start execution
        let handle = StreamHandle {
            plan: physical_plan,
            coordinator,
            metrics: Arc::new(StreamMetrics::new()),
        };

        Ok(handle)
    }

    /// Execute and collect results (for testing)
    pub async fn collect_stream(self, duration: Duration) -> Result<Vec<RecordBatch>>;

    /// Write to sink
    pub async fn write_stream(self, sink: Arc<dyn StreamSink>) -> Result<StreamHandle>;
}

pub struct StreamHandle {
    plan: Arc<dyn ExecutionPlan>,
    coordinator: Arc<CheckpointCoordinator>,
    metrics: Arc<StreamMetrics>,
}

impl StreamHandle {
    /// Stop streaming execution
    pub async fn stop(&self) -> Result<()>;

    /// Trigger savepoint
    pub async fn savepoint(&self) -> Result<SavepointId>;

    /// Get metrics
    pub fn metrics(&self) -> &StreamMetrics;

    /// Scale up/down
    pub async fn rescale(&self, parallelism: usize) -> Result<()>;
}
```

### 11. Monitoring and Metrics

```rust
pub struct StreamMetrics {
    /// Input rate (records/sec)
    pub input_rate: Arc<AtomicU64>,

    /// Output rate (records/sec)
    pub output_rate: Arc<AtomicU64>,

    /// Current watermark
    pub watermark: Arc<AtomicI64>,

    /// Checkpoint metrics
    pub checkpoint_duration: Arc<AtomicU64>,
    pub checkpoint_size: Arc<AtomicU64>,

    /// State size
    pub state_size: Arc<AtomicU64>,

    /// Latency histogram
    pub latency: Arc<Mutex<HdrHistogram>>,

    /// Back pressure indicators
    pub backpressure: Arc<AtomicBool>,
}

pub trait MetricsReporter: Send + Sync {
    /// Report metrics periodically
    fn report(&self, metrics: &StreamMetrics);
}

/// Prometheus metrics reporter
pub struct PrometheusReporter {
    registry: prometheus::Registry,
}

/// CloudWatch metrics reporter  
pub struct CloudWatchReporter {
    client: aws_sdk_cloudwatch::Client,
}
```

## Implementation Phases

### Phase 1: Foundation (MVP)

1. Core streaming traits and abstractions
2. Basic in-memory state management
3. Simple tumbling windows
4. Kafka source/sink
5. Manual watermark generation

### Phase 2: Core Streaming

1. All window types (sliding, session)
2. Keyed stream partitioning
3. Stream-stream joins
4. RocksDB state backend
5. Automatic watermark generation

### Phase 3: Fault Tolerance

1. Checkpoint coordination
2. Barrier alignment
3. State recovery
4. Exactly-once semantics
5. Savepoints

### Phase 4: Advanced Features

1. Pattern matching (CEP)
2. Dynamic scaling
3. State TTL
4. Side outputs for late data
5. Incremental checkpoints

### Phase 5: Production Ready

1. Multi-region support
2. Schema evolution
3. State migration tools
4. Advanced monitoring
5. Performance optimizations

## Trade-offs

### Advantages of This Approach

1. **Leverages DataFusion's strengths**: Arrow integration, SQL parser, optimizers
2. **Incremental complexity**: Can start simple and add features
3. **Maintains compatibility**: Regular DataFusion queries work unchanged
4. **Language native**: Pure Rust, no JVM overhead
5. **Flexible**: Both SQL and programmatic APIs

### Disadvantages

1. **Implementation complexity**: Building streaming from scratch is non-trivial
2. **Ecosystem maturity**: Less mature than Flink/Spark Streaming
3. **Maintenance burden**: Need to maintain streaming layer ourselves
4. **Performance tuning**: Requires optimization work to match established systems

### Alternative Approaches Considered

1. **Fork DataFusion**: Too much divergence, lose upstream improvements
2. **Use Arroyo**: Limited to SQL API, less control
3. **Wrap Flink**: JVM overhead, complex integration
4. **Build from scratch**: Lose DataFusion's benefits

## Consequences

### Positive

- Full control over streaming semantics
- Tight integration with batch processing
- Single engine for both batch and streaming
- Rust performance and safety
- Cloud-native from the start

### Negative

- Significant development effort required
- Need to solve complex distributed systems problems
- Testing streaming systems is challenging
- Documentation and examples needed

## References

- [Apache Flink Architecture](https://nightlies.apache.org/flink/flink-docs-master/docs/concepts/flink-architecture/)
- [Arroyo Stream Processing](https://www.arroyo.dev/docs)
- [DataFusion ExecutionPlan](https://docs.rs/datafusion/latest/datafusion/physical_plan/trait.ExecutionPlan.html)
- [Spark Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Chandy-Lamport Algorithm](https://en.wikipedia.org/wiki/Chandy-Lamport_algorithm)
- [Google Dataflow Model](https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf)