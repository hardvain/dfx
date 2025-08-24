# ADR-0004: Streaming, ETL, and Query Implementation

## Status
Accepted

## Context
DFX aims to be a unified engine supporting streaming, ETL, and query workloads on top of Apache DataFusion. Each workload type has different requirements and characteristics that need to be addressed.

## Decision

We will implement three distinct but integrated modes:
1. **Query Mode**: Leverage DataFusion's existing capabilities for analytical queries
2. **ETL Mode**: Use DataFusion's batch processing with additional connectors
3. **Streaming Mode**: Extend DataFusion with streaming-specific operators

## Architecture Overview

```rust
pub struct DfxEngine {
    /// DataFusion session context
    session: SessionContext,
    
    /// Mode-specific configurations
    mode: EngineMode,
    
    /// State backend for streaming
    state_backend: Option<Arc<dyn StateBackend>>,
    
    /// Checkpoint coordinator for streaming
    checkpoint_coordinator: Option<Arc<CheckpointCoordinator>>,
}

pub enum EngineMode {
    Query(QueryConfig),
    ETL(ETLConfig),
    Streaming(StreamingConfig),
}
```

---

## 1. Query Mode

### Overview
Query mode leverages DataFusion's existing analytical query capabilities with minimal extensions. This is for OLAP-style queries on bounded datasets.

### What DataFusion Provides (Out-of-the-box)
- ✅ SQL parsing and planning
- ✅ Parquet, CSV, JSON, Avro file reading
- ✅ All SQL operations (SELECT, JOIN, GROUP BY, WINDOW, etc.)
- ✅ Query optimization (20+ optimizer rules)
- ✅ Parallel execution with partitioning
- ✅ Memory management and disk spilling
- ✅ Arrow columnar processing
- ✅ Basic S3 support via object_store crate

### What We Need to Add
- ❌ Enterprise catalog integration (Hive Metastore, AWS Glue, Unity Catalog)
- ❌ Advanced cloud storage features (request signing, IAM roles)
- ❌ Query result caching layer
- ❌ Custom UDFs for domain-specific logic
- ❌ Query history and monitoring

### DfxFrame API Usage

```rust
// Example: Analytical query on Parquet files
async fn query_example() -> Result<()> {
    let ctx = DfxEngine::new(EngineMode::Query(QueryConfig::default()));
    
    // Register data sources
    let df = ctx.read_parquet("s3://bucket/data/*.parquet")
        .await?
        .filter(col("amount").gt(lit(100)))?
        .aggregate(
            vec![col("category")],
            vec![sum(col("amount")).alias("total")]
        )?
        .sort(vec![col("total").sort(false, true)])?;
    
    // Execute and collect results
    let results = df.collect().await?;
    
    // Or use SQL
    ctx.sql("
        SELECT category, SUM(amount) as total
        FROM parquet_scan('s3://bucket/data/*.parquet')
        WHERE amount > 100
        GROUP BY category
        ORDER BY total DESC
    ").await?.show().await?;
    
    Ok(())
}
```

### Logical Plan

```rust
// Query mode uses standard DataFusion logical plans
LogicalPlan::Aggregate {
    input: Box<LogicalPlan>,
    group_expr: Vec<Expr>,
    aggr_expr: Vec<Expr>,
    schema: DFSchemaRef,
}

// No custom extensions needed for basic queries
```

### Execution Plan

```rust
// Uses DataFusion's existing ExecutionPlan implementations
impl ExecutionPlan for HashAggregateExec {
    fn execute(&self, partition: usize, context: Arc<TaskContext>) 
        -> Result<SendableRecordBatchStream>;
}

// Query optimization through DataFusion's optimizer rules
pub fn optimize_query_plan(plan: LogicalPlan) -> Result<LogicalPlan> {
    // Apply DataFusion's standard optimization rules
    // - Predicate pushdown
    // - Projection pushdown  
    // - Join reordering
    // - Common subexpression elimination
}
```

---

## 2. ETL Mode

### Overview
ETL mode focuses on batch data transformation and movement between systems. Uses DataFusion's batch processing with significant additional connectors and transformations.

### What DataFusion Provides
- ✅ Batch execution engine
- ✅ Basic file reading (Parquet, CSV, JSON)
- ✅ Data transformations (filter, project, join, aggregate)
- ✅ Basic Parquet writing
- ✅ Memory management for large datasets

### What We Need to Add
- ❌ **Database Connectors**: JDBC, ODBC, native drivers (Postgres, MySQL, etc.)
- ❌ **Advanced Write Operations**: 
  - Partitioned writes
  - Atomic multi-file commits
  - Format-specific writers (Iceberg, Delta Lake, Hudi)
- ❌ **CDC Support**: Change data capture and merge operations
- ❌ **Data Quality**: Validation, profiling, cleansing operators
- ❌ **Orchestration**: Job scheduling, dependency management
- ❌ **Incremental Processing**: Watermark tracking, incremental loads
- ❌ **Transaction Support**: ACID guarantees for multi-table operations

### DfxFrame API Usage

```rust
// Example: ETL pipeline from multiple sources to data lake
async fn etl_example() -> Result<()> {
    let ctx = DfxEngine::new(EngineMode::ETL(ETLConfig {
        parallelism: 16,
        memory_limit: 8_000_000_000, // 8GB
        spill_to_disk: true,
    }));
    
    // Extract from multiple sources
    let orders = ctx.read_postgres("postgres://db/orders")
        .await?;
    
    let customers = ctx.read_mysql("mysql://db/customers")
        .await?;
    
    // Transform: Join and enrich
    let enriched = orders
        .join(customers, JoinType::Inner, &["customer_id"], &["id"])?
        .with_column("revenue", col("quantity") * col("price"))?
        .drop_columns(&["internal_id", "created_at"])?;
    
    // Load to data lake with partitioning
    enriched
        .repartition(Partitioning::Hash(vec![col("order_date")], 32))?
        .write_parquet("s3://lake/orders/", WriteMode::Overwrite)
        .with_partition_by(vec!["year", "month"])
        .with_compression(CompressionType::Snappy)
        .await?;
    
    Ok(())
}

// Example: CDC-based incremental ETL
async fn incremental_etl_example() -> Result<()> {
    let ctx = DfxEngine::new(EngineMode::ETL(ETLConfig::default()));
    
    // Read CDC events from Kafka
    let cdc_events = ctx.read_kafka(KafkaConfig {
        topic: "mysql.binlog.orders",
        format: MessageFormat::DebeziumJson,
    }).await?;
    
    // Apply CDC changes to target
    cdc_events
        .apply_cdc_to_iceberg("s3://warehouse/orders", MergeStrategy::Upsert)
        .await?;
    
    Ok(())
}
```

### Logical Plan

```rust
// ETL-specific logical plan extensions
#[derive(Debug)]
pub struct WriteTableNode {
    pub input: LogicalPlan,
    pub table_name: String,
    pub write_mode: WriteMode,
    pub partition_by: Vec<String>,
    pub schema: DFSchemaRef,
}

impl UserDefinedLogicalNodeCore for WriteTableNode {
    fn name(&self) -> &str;
    fn inputs(&self) -> Vec<&LogicalPlan>;
    fn schema(&self) -> &DFSchemaRef;
    fn expressions(&self) -> Vec<Expr>;
}

// CDC merge operation
pub struct CDCMergeNode {
    pub source: LogicalPlan,
    pub target_table: String,
    pub merge_keys: Vec<String>,
    pub strategy: MergeStrategy,
}
```

### Execution Plan

```rust
// ETL-specific execution plans
pub struct ParallelWriteExec {
    input: Arc<dyn ExecutionPlan>,
    target_url: String,
    format: FileFormat,
    partition_by: Vec<String>,
    parallelism: usize,
}

impl ExecutionPlan for ParallelWriteExec {
    fn execute(&self, partition: usize, context: Arc<TaskContext>) 
        -> Result<SendableRecordBatchStream> {
        // Parallel write to multiple files
        // Handle partitioning and bucketing
        // Manage transaction consistency
    }
}

// Connector execution plans
pub struct JDBCSourceExec {
    connection: Arc<dyn DatabaseConnection>,
    query: String,
    fetch_size: usize,
}

pub struct S3SinkExec {
    bucket: String,
    prefix: String,
    format: FileFormat,
    writer_properties: WriterProperties,
}
```

---

## 3. Streaming Mode

### Overview
Streaming mode requires extensive extensions to DataFusion for unbounded data processing. DataFusion has minimal streaming support, so most features need to be built from scratch.

### What DataFusion Provides (Limited)
- ✅ `Stream` trait for async record batch streams
- ✅ `SendableRecordBatchStream` abstraction
- ⚠️ Experimental `StreamTable` trait (not production-ready)
- ⚠️ Experimental `SymmetricHashJoinExec` for unbounded joins
- ✅ `ExecutionPlan` trait we can extend

### What We Need to Build (Almost Everything)
- ❌ **Streaming Sources**: Kafka, Kinesis, Pulsar, WebSocket connectors
- ❌ **Watermark System**: Generation, propagation, alignment
- ❌ **Window Operators**: Tumbling, sliding, session windows
- ❌ **State Management**: Key-value state, state backends, state TTL
- ❌ **Checkpointing**: Barrier injection, alignment, state snapshots
- ❌ **Exactly-Once Semantics**: End-to-end guarantees
- ❌ **Stream Joins**: Time-bounded, temporal joins
- ❌ **Pattern Detection**: Complex event processing (CEP)
- ❌ **Late Data Handling**: Allowed lateness, side outputs
- ❌ **Backpressure**: Flow control between operators
- ❌ **Stream Sinks**: With transactional guarantees
- ❌ **Recovery**: From checkpoints/savepoints

### DfxFrame API Usage

```rust
// Example: Real-time analytics with windowing
async fn streaming_example() -> Result<()> {
    let ctx = DfxEngine::new(EngineMode::Streaming(StreamingConfig {
        checkpoint_interval: Duration::from_secs(60),
        watermark_interval: Duration::from_secs(1),
        state_backend: StateBackendType::RocksDB,
    }));
    
    // Create stream from Kafka
    let events = ctx.stream_from_kafka(KafkaConfig {
        brokers: vec!["localhost:9092"],
        topic: "events",
        consumer_group: "dfx-processor",
    })
    .await?
    .with_watermark("event_time", Duration::from_secs(5))?;
    
    // Tumbling window aggregation
    let windowed = events
        .key_by(vec!["user_id"])?
        .tumbling_window("event_time", Duration::from_secs(60))?
        .aggregate(
            vec![col("user_id")],
            vec![
                count(col("*")).alias("event_count"),
                sum(col("amount")).alias("total_amount"),
            ]
        )?;
    
    // Write results to sink
    windowed.write_to_kafka(KafkaConfig {
        brokers: vec!["localhost:9092"],
        topic: "aggregated_events",
    }).await?;
    
    Ok(())
}
```

### 3.1 Sources

#### Implementation

```rust
/// Kafka source as TableProvider
pub struct KafkaTableProvider {
    config: KafkaConfig,
    schema: SchemaRef,
    watermark_config: Option<WatermarkConfig>,
}

#[async_trait]
impl TableProvider for KafkaTableProvider {
    async fn scan(
        &self,
        _state: &SessionState,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>>;
}

/// Execution plan for Kafka streaming
pub struct KafkaStreamExec {
    consumer: Arc<StreamConsumer>,
    schema: SchemaRef,
    watermark_generator: Option<Arc<dyn WatermarkGenerator>>,
}

impl ExecutionPlan for KafkaStreamExec {
    fn execute(&self, partition: usize, context: Arc<TaskContext>) 
        -> Result<SendableRecordBatchStream> {
        // Create stream that:
        // 1. Polls Kafka for messages
        // 2. Deserializes based on format (JSON, Avro, Protobuf)
        // 3. Converts to Arrow RecordBatch
        // 4. Generates watermarks if configured
        // 5. Manages offsets for exactly-once semantics
    }
}
```

#### Examples

```rust
// Example: Multiple source types
async fn source_examples() -> Result<()> {
    let ctx = DfxEngine::streaming();
    
    // Kafka source with JSON
    let kafka_stream = ctx.stream_from_kafka(KafkaConfig {
        brokers: vec!["broker1:9092"],
        topic: "events",
        format: MessageFormat::Json,
        consumer_group: "dfx-1",
    }).await?;
    
    // Kinesis source with Avro
    let kinesis_stream = ctx.stream_from_kinesis(KinesisConfig {
        stream_name: "clickstream",
        region: "us-east-1",
        format: MessageFormat::Avro { 
            schema_registry: "http://schema-registry:8081" 
        },
    }).await?;
    
    // WebSocket source
    let ws_stream = ctx.stream_from_websocket(WebSocketConfig {
        url: "wss://api.example.com/stream",
        reconnect: true,
    }).await?;
    
    // File source (for testing)
    let file_stream = ctx.stream_from_csv("data/stream.csv")
        .with_rate_limit(1000) // 1000 records/sec
        .await?;
    
    Ok(())
}
```

### 3.2 Streaming-Specific Operators

#### Window Operations

```rust
/// Tumbling window implementation
pub struct TumblingWindowExec {
    input: Arc<dyn ExecutionPlan>,
    window_size: Duration,
    time_column: String,
    group_expr: Vec<Arc<dyn PhysicalExpr>>,
    aggr_expr: Vec<Arc<dyn AggregateExpr>>,
    state: Arc<Mutex<HashMap<Window, AggregateState>>>,
    watermark: Arc<AtomicI64>,
}

impl ExecutionPlan for TumblingWindowExec {
    fn execute(&self, partition: usize, context: Arc<TaskContext>) 
        -> Result<SendableRecordBatchStream> {
        // 1. Receive input batches
        // 2. Assign records to windows based on event time
        // 3. Update window aggregates in state
        // 4. When watermark passes window end:
        //    - Emit window results
        //    - Clear window state
        // 5. Handle late data based on allowed lateness
    }
}
```

#### Examples

```rust
// Example: Various window types
async fn window_examples() -> Result<()> {
    let stream = get_event_stream().await?;
    
    // Tumbling window: Non-overlapping fixed windows
    let tumbling = stream
        .tumbling_window("event_time", Duration::from_secs(60))?
        .aggregate(
            vec![col("product_id")],
            vec![count(col("*")).alias("sales_count")]
        )?;
    
    // Sliding window: Overlapping windows
    let sliding = stream
        .sliding_window(
            "event_time",
            Duration::from_secs(60),  // window size
            Duration::from_secs(30),  // slide interval
        )?
        .aggregate(
            vec![col("user_id")],
            vec![avg(col("response_time")).alias("avg_response")]
        )?;
    
    // Session window: Dynamic windows based on activity
    let sessions = stream
        .key_by(vec!["session_id"])?
        .session_window("event_time", Duration::from_secs(300))? // 5 min gap
        .aggregate(
            vec![col("session_id")],
            vec![
                min(col("event_time")).alias("session_start"),
                max(col("event_time")).alias("session_end"),
                count(col("*")).alias("event_count"),
            ]
        )?;
    
    Ok(())
}

// Example: Stateful operations
async fn stateful_examples() -> Result<()> {
    let stream = get_event_stream().await?;
    
    // Keyed state processing
    let stateful = stream
        .key_by(vec!["user_id"])?
        .map_with_state(|batch, state| {
            // Access and update per-key state
            // State is automatically partitioned by key
            // State is checkpointed for fault tolerance
        })?;
    
    // Stream-stream join
    let orders = get_order_stream().await?;
    let payments = get_payment_stream().await?;
    
    let joined = orders
        .join_stream(
            payments,
            vec![("order_id", "order_id")],
            JoinType::Inner,
        )?
        .within_time_bounds(Duration::from_secs(300))?; // 5 min window
    
    // Pattern detection (CEP)
    let patterns = stream
        .key_by(vec!["user_id"])?
        .match_pattern(
            Pattern::sequence()
                .then("login", col("event_type").eq(lit("login")))
                .then("add_cart", col("event_type").eq(lit("add_to_cart")))
                .within(Duration::from_secs(600))
        )?;
    
    Ok(())
}
```

### 3.3 Sinks

#### Implementation

```rust
/// Streaming sink trait
pub trait StreamSink: Send + Sync {
    /// Write batch to sink
    async fn write(&self, batch: RecordBatch) -> Result<()>;
    
    /// Commit for exactly-once semantics
    async fn commit(&self, checkpoint_id: CheckpointId) -> Result<()>;
    
    /// Rollback on failure
    async fn rollback(&self, checkpoint_id: CheckpointId) -> Result<()>;
}

/// Kafka sink implementation
pub struct KafkaSink {
    producer: Arc<FutureProducer>,
    topic: String,
    key_extractor: Option<Arc<dyn PhysicalExpr>>,
}

impl StreamSink for KafkaSink {
    async fn write(&self, batch: RecordBatch) -> Result<()> {
        // 1. Extract keys if configured
        // 2. Serialize records to configured format
        // 3. Send to Kafka with proper partitioning
        // 4. Handle back-pressure
    }
}
```

#### Examples

```rust
// Example: Various sink types
async fn sink_examples() -> Result<()> {
    let processed_stream = get_processed_stream().await?;
    
    // Kafka sink with exactly-once
    processed_stream.clone()
        .write_to_kafka(KafkaSinkConfig {
            brokers: vec!["broker1:9092"],
            topic: "output",
            key_column: Some("user_id"),
            format: MessageFormat::Json,
            exactly_once: true,
        })
        .await?;
    
    // Database sink with batching
    processed_stream.clone()
        .write_to_postgres(PostgresSinkConfig {
            connection_string: "postgres://localhost/db",
            table: "results",
            batch_size: 1000,
            flush_interval: Duration::from_secs(5),
        })
        .await?;
    
    // S3 sink with partitioning
    processed_stream.clone()
        .write_to_s3(S3SinkConfig {
            bucket: "data-lake",
            prefix: "events/",
            format: FileFormat::Parquet,
            partition_by: vec!["date", "hour"],
            file_size_limit: 128_000_000, // 128MB
        })
        .await?;
    
    // Multiple sinks (fan-out)
    let handle = processed_stream
        .write_to_multiple(vec![
            Box::new(kafka_sink),
            Box::new(metrics_sink),
            Box::new(archive_sink),
        ])
        .await?;
    
    Ok(())
}
```

### 3.4 State Handling

#### Implementation

```rust
/// State backend abstraction
pub trait StateBackend: Send + Sync {
    /// Create a new state store
    fn create_store<K, V>(&self, name: &str) -> Arc<dyn StateStore<K, V>>
    where
        K: Hash + Eq + Send + Sync + 'static,
        V: Serialize + DeserializeOwned + Send + Sync + 'static;
    
    /// Create checkpoint
    async fn checkpoint(&self) -> Result<CheckpointHandle>;
    
    /// Restore from checkpoint
    async fn restore(&self, handle: CheckpointHandle) -> Result<()>;
}

/// In-memory state backend
pub struct InMemoryBackend {
    stores: Arc<RwLock<HashMap<String, Arc<dyn Any + Send + Sync>>>>,
}

/// RocksDB state backend for larger state
pub struct RocksDBBackend {
    db: Arc<rocksdb::DB>,
    path: PathBuf,
}

/// State store operations
pub trait StateStore<K, V>: Send + Sync {
    async fn get(&self, key: &K) -> Result<Option<V>>;
    async fn put(&self, key: K, value: V) -> Result<()>;
    async fn delete(&self, key: &K) -> Result<()>;
    fn iter(&self) -> Box<dyn Iterator<Item=(K, V)> + '_>;
}
```

#### Examples

```rust
// Example: Different state types
async fn state_examples() -> Result<()> {
    let stream = get_event_stream().await?;
    
    // Value state: Single value per key
    let counted = stream
        .key_by(vec!["user_id"])?
        .map_with_value_state(|batch, state: &mut ValueState<i64>| {
            // Get current count
            let count = state.get().unwrap_or(0);
            // Update count
            state.put(count + batch.num_rows() as i64);
            // Return updated batch with count
        })?;
    
    // List state: List of values per key
    let recent_events = stream
        .key_by(vec!["session_id"])?
        .map_with_list_state(|batch, state: &mut ListState<Event>| {
            // Add new events
            state.add_all(extract_events(batch));
            // Keep only last 100
            if state.len() > 100 {
                state.retain_last(100);
            }
        })?;
    
    // Map state: Key-value pairs per key
    let user_properties = stream
        .key_by(vec!["user_id"])?
        .map_with_map_state(|batch, state: &mut MapState<String, Value>| {
            // Update user properties
            for (key, value) in extract_properties(batch) {
                state.put(key, value);
            }
        })?;
    
    // TTL state: Automatic expiration
    let cache = stream
        .key_by(vec!["key"])?
        .map_with_ttl_state(
            |batch, state: &mut TtlState<Vec<u8>>| {
                // State automatically expires after TTL
                state.put_with_ttl(
                    extract_value(batch),
                    Duration::from_secs(3600), // 1 hour TTL
                );
            }
        )?;
    
    Ok(())
}
```

### 3.5 Checkpointing and Barrier Alignment

#### Implementation

```rust
/// Checkpoint coordinator
pub struct CheckpointCoordinator {
    interval: Duration,
    storage: Arc<dyn CheckpointStorage>,
    pending_checkpoints: Arc<RwLock<HashMap<CheckpointId, CheckpointStatus>>>,
}

impl CheckpointCoordinator {
    /// Trigger a new checkpoint
    pub async fn trigger_checkpoint(&self) -> Result<CheckpointId> {
        // 1. Generate checkpoint ID
        // 2. Inject barriers into all source streams
        // 3. Track barrier progress
        // 4. Coordinate state snapshots
    }
}

/// Checkpoint barrier for stream alignment
pub struct CheckpointBarrier {
    id: CheckpointId,
    timestamp: i64,
}

/// Barrier buffer for alignment
pub struct BarrierBuffer {
    pending_barriers: HashMap<usize, CheckpointBarrier>,
    buffered_records: HashMap<usize, Vec<RecordBatch>>,
}

impl BarrierBuffer {
    pub fn process(&mut self, input: usize, element: StreamElement) 
        -> Result<BufferResult> {
        // 1. If barrier: store and check alignment
        // 2. If all barriers aligned: trigger checkpoint
        // 3. If record: buffer if barriers pending
        // 4. Release buffered records after checkpoint
    }
}
```

#### Examples

```rust
// Example: Checkpoint configuration
async fn checkpoint_examples() -> Result<()> {
    // Configure checkpointing
    let ctx = DfxEngine::streaming_with_config(StreamingConfig {
        checkpoint: CheckpointConfig {
            interval: Duration::from_secs(60),
            min_pause: Duration::from_secs(10),
            timeout: Duration::from_secs(600),
            max_concurrent: 1,
            mode: CheckpointingMode::ExactlyOnce,
        },
        state_backend: StateBackendConfig::RocksDB {
            path: "/var/dfx/state",
            cache_size: 256_000_000,
        },
    });
    
    // Create pipeline with checkpointing
    let pipeline = ctx
        .stream_from_kafka(kafka_config).await?
        .key_by(vec!["user_id"])?
        .map_with_state(stateful_computation)?
        .write_to_kafka(output_config).await?;
    
    // Manual checkpoint operations
    let handle = pipeline.get_handle();
    
    // Trigger savepoint for upgrades
    let savepoint_id = handle.savepoint().await?;
    println!("Created savepoint: {}", savepoint_id);
    
    // Monitor checkpoint metrics
    let metrics = handle.checkpoint_metrics();
    println!("Last checkpoint duration: {:?}", metrics.last_duration);
    println!("State size: {} bytes", metrics.state_size);
    
    // Restore from checkpoint after failure
    let restored_ctx = DfxEngine::restore_from_checkpoint(
        checkpoint_id,
        storage_config,
    ).await?;
    
    Ok(())
}

// Example: Exactly-once semantics
async fn exactly_once_example() -> Result<()> {
    let ctx = DfxEngine::streaming();
    
    // Pipeline with exactly-once guarantees
    let pipeline = ctx
        .stream_from_kafka(KafkaConfig {
            brokers: vec!["broker1:9092"],
            topic: "input",
            consumer_group: "exactly-once-processor",
            isolation_level: IsolationLevel::ReadCommitted,
        })
        .await?
        .key_by(vec!["transaction_id"])?
        .map_with_state(|batch, state| {
            // Deduplication using state
            // Each record processed exactly once
        })?
        .write_to_kafka(KafkaSinkConfig {
            brokers: vec!["broker1:9092"],
            topic: "output",
            transactional_id: Some("dfx-producer-1"),
            idempotence: true,
        })
        .await?;
    
    Ok(())
}
```

### 3.6 Watermarking

#### Implementation

```rust
/// Watermark generator trait
pub trait WatermarkGenerator: Send + Sync {
    /// Extract timestamp from record
    fn extract_timestamp(&self, batch: &RecordBatch, row: usize) -> Result<i64>;
    
    /// Generate watermark based on observed timestamps
    fn generate_watermark(&mut self, timestamp: i64) -> Option<i64>;
}

/// Bounded out-of-orderness watermark generator
pub struct BoundedOutOfOrdernessGenerator {
    max_out_of_orderness: Duration,
    max_timestamp: i64,
}

impl WatermarkGenerator for BoundedOutOfOrdernessGenerator {
    fn generate_watermark(&mut self, timestamp: i64) -> Option<i64> {
        // Update max timestamp
        self.max_timestamp = self.max_timestamp.max(timestamp);
        // Generate watermark with allowed lateness
        Some(self.max_timestamp - self.max_out_of_orderness.as_millis() as i64)
    }
}

/// Watermark propagation through operators
pub fn propagate_watermark(metadata: &HashMap<String, String>) -> Option<i64> {
    metadata.get("watermark")
        .and_then(|w| w.parse::<i64>().ok())
}

pub fn attach_watermark(batch: RecordBatch, watermark: i64) -> RecordBatch {
    // Attach watermark to RecordBatch metadata
    let mut metadata = batch.schema().metadata().clone();
    metadata.insert("watermark".to_string(), watermark.to_string());
    // Return batch with updated schema metadata
}
```

#### Examples

```rust
// Example: Different watermark strategies
async fn watermark_examples() -> Result<()> {
    let ctx = DfxEngine::streaming();
    
    // Fixed delay watermarks
    let fixed_delay = ctx
        .stream_from_kafka(kafka_config).await?
        .with_watermark("event_time", Duration::from_secs(5))?;
    
    // Periodic watermarks
    let periodic = ctx
        .stream_from_kafka(kafka_config).await?
        .with_periodic_watermark(
            "event_time",
            Duration::from_secs(1), // emit every second
            Duration::from_secs(10), // max delay
        )?;
    
    // Custom watermark generator
    let custom = ctx
        .stream_from_kafka(kafka_config).await?
        .with_custom_watermark(Box::new(CustomWatermarkGenerator {
            // Implement domain-specific logic
        }))?;
    
    // Handle late data
    let with_late_data = ctx
        .stream_from_kafka(kafka_config).await?
        .with_watermark("event_time", Duration::from_secs(5))?
        .tumbling_window("event_time", Duration::from_secs(60))?
        .with_allowed_lateness(Duration::from_secs(300))? // 5 min
        .with_late_data_handler(|late_records| {
            // Send to dead letter queue
            // Or update results
        })?;
    
    Ok(())
}

// Example: Watermark alignment in joins
async fn watermark_join_example() -> Result<()> {
    let orders = get_order_stream()
        .await?
        .with_watermark("order_time", Duration::from_secs(10))?;
    
    let shipments = get_shipment_stream()
        .await?
        .with_watermark("ship_time", Duration::from_secs(30))?;
    
    // Join with watermark alignment
    let joined = orders
        .join_stream(
            shipments,
            vec![("order_id", "order_id")],
            JoinType::Left,
        )?
        .with_watermark_alignment(WatermarkAlignment::MinWatermark)?;
    // Result stream's watermark = min(orders.watermark, shipments.watermark)
    
    Ok(())
}
```

### Logical Plan Extensions for Streaming

```rust
/// Streaming-specific logical plan nodes
pub enum StreamingLogicalPlan {
    /// Watermark generation
    Watermark(WatermarkNode),
    
    /// Window aggregation
    WindowAggregate(WindowAggregateNode),
    
    /// Stream-stream join
    StreamJoin(StreamJoinNode),
    
    /// Keyed operation
    KeyBy(KeyByNode),
    
    /// Stateful processing
    StatefulProcess(StatefulProcessNode),
}

/// Example: Adding watermark to logical plan
impl DfxFrame {
    pub fn with_watermark(self, column: &str, delay: Duration) -> Result<Self> {
        let watermark_node = WatermarkNode {
            input: self.plan,
            watermark_column: column.to_string(),
            max_delay: delay,
            schema: self.schema,
        };
        
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(watermark_node),
        });
        
        Ok(Self { plan, ..self })
    }
}
```

### Physical Plan Extensions for Streaming

```rust
/// Custom planner for streaming extensions
pub struct StreamingExtensionPlanner;

#[async_trait]
impl ExtensionPlanner for StreamingExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // Convert logical streaming nodes to physical execution plans
        
        if let Some(watermark) = node.as_any().downcast_ref::<WatermarkNode>() {
            return Ok(Some(Arc::new(WatermarkExec {
                input: physical_inputs[0].clone(),
                column: watermark.watermark_column.clone(),
                max_delay: watermark.max_delay,
            })));
        }
        
        if let Some(window) = node.as_any().downcast_ref::<WindowAggregateNode>() {
            return Ok(Some(create_window_exec(window, physical_inputs)?));
        }
        
        // Handle other streaming extensions...
        Ok(None)
    }
}

/// Register streaming extensions with DataFusion
pub fn create_streaming_session() -> SessionContext {
    let config = SessionConfig::new();
    let runtime = Arc::new(RuntimeEnv::default());
    
    let planner = DefaultPhysicalPlanner::with_extension_planners(vec![
        Arc::new(StreamingExtensionPlanner),
    ]);
    
    let state = SessionState::with_config_rt_planner(
        config,
        runtime,
        Arc::new(planner),
    );
    
    SessionContext::new_with_state(state)
}
```

---

## Reality Check: DataFusion Coverage

| Mode | DataFusion Provides | We Must Build | Effort |
|------|-------------------|--------------|---------|
| **Query** | 90% (SQL engine, optimization, execution) | 10% (catalogs, monitoring) | **Low** |
| **ETL** | 50% (transformations, basic I/O) | 50% (connectors, writes, CDC) | **Medium** |
| **Streaming** | 10% (basic traits) | 90% (everything else) | **High** |

## Implementation Approach

### Phase 1: Query Mode (Quick Win)
**Timeline: 1-2 months**
- Use DataFusion as-is for analytical queries
- Add catalog integration (Hive, Glue)
- Implement result caching
- **Delivers immediate value with minimal effort**

### Phase 2: ETL Mode (Moderate Extension)
**Timeline: 3-4 months**
- Build JDBC/ODBC connectors
- Implement partitioned parallel writes
- Add Iceberg/Delta Lake support
- Build CDC merge operators
- **Significant work but achievable by extending DataFusion**

### Phase 3: Streaming Mode (Major Development)
**Timeline: 6-12 months**

This is essentially building a streaming engine on top of DataFusion:

1. **Core Streaming Runtime** (2-3 months)
   - Watermark system
   - Basic windowing
   - State management
   
2. **Connectors** (2-3 months)
   - Kafka source/sink
   - Other streaming sources
   
3. **Advanced Features** (3-4 months)
   - Checkpointing
   - Exactly-once semantics
   - Stream joins
   - Pattern detection
   
4. **Production Hardening** (2-3 months)
   - Performance optimization
   - Fault tolerance
   - Monitoring

**Note**: Consider using Apache Flink's design patterns or even evaluating if we should use Flink/Arroyo instead of building from scratch.

---

## Trade-offs

### Query Mode
**Pros:**
- Minimal implementation effort
- Full DataFusion optimization benefits
- Excellent performance for OLAP

**Cons:**
- Limited to bounded data
- No real-time capabilities

### ETL Mode
**Pros:**
- Good balance of batch performance
- Reuses DataFusion optimizations
- Handles large-scale transformations

**Cons:**
- Not suitable for low-latency
- Requires orchestration for scheduling

### Streaming Mode
**Pros:**
- Real-time processing
- Exactly-once semantics
- Stateful computations

**Cons:**
- Significant implementation complexity
- Higher resource requirements
- More complex deployment

---

## Decision Rationale

This three-mode approach allows us to:
1. **Quickly deliver value** with Query and ETL modes using DataFusion's existing capabilities
2. **Differentiate** with a unified API across all three modes
3. **Incrementally build** streaming capabilities without blocking other features
4. **Optimize separately** for each workload type

The unified DfxFrame API provides a consistent interface while allowing mode-specific optimizations underneath.