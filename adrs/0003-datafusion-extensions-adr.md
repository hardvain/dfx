# ADR-0003: DataFusion Extension Points for Production-Ready Implementation

## Status
Proposed

## Context
To build DFX as a production-ready streaming/ETL and query engine on top of Apache DataFusion, we need to understand and implement all the extension points that DataFusion provides. DataFusion is designed as an extensible query engine, but turning it into a complete data platform requires implementing numerous extensions for streaming, storage, optimization, and production operations.

## Decision

We will systematically implement DataFusion's extension points to create a comprehensive data processing platform. This involves extending the core engine with custom implementations for streaming support, advanced storage formats, ETL orchestration, and production-grade features.

## DataFusion Extension Points

### 1. Catalog & Table Providers

#### Extension Points
```rust
#[async_trait]
pub trait CatalogProvider: Sync + Send {
    fn as_any(&self) -> &dyn Any;
    fn schema_names(&self) -> Vec<String>;
    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>>;
}

#[async_trait]
pub trait SchemaProvider: Sync + Send {
    fn as_any(&self) -> &dyn Any;
    fn table_names(&self) -> Vec<String>;
    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>>;
    fn table_exist(&self, name: &str) -> bool;
}

#[async_trait]
pub trait TableProvider: Sync + Send {
    fn as_any(&self) -> &dyn Any;
    fn schema(&self) -> SchemaRef;
    fn table_type(&self) -> TableType;
    async fn scan(&self, ...) -> Result<Arc<dyn ExecutionPlan>>;
    fn supports_filter_pushdown(&self, filter: &Expr) -> Result<TableProviderFilterPushDown>;
    async fn insert_into(&self, ...) -> Result<()>;
    fn get_table_definition(&self) -> Option<&str>;
    fn get_logical_plan(&self) -> Option<&LogicalPlan>;
}
```

#### Production Requirements
- **Multi-catalog support**: Hive Metastore, AWS Glue, custom catalog
- **Schema evolution**: Handle schema changes over time
- **Partition pruning**: Efficient partition elimination
- **Statistics**: Table/column statistics for optimization
- **Access control**: Fine-grained permissions at table/column level

### 2. Custom Data Sources

#### Implementation Requirements
```rust
pub struct StreamingTableProvider {
    source: Box<dyn StreamSource>,
    watermark: Option<WatermarkStrategy>,
    state_backend: Arc<StateBackend>,
}

pub trait FileFormat: Send + Sync + Debug {
    fn as_any(&self) -> &dyn Any;
    async fn infer_schema(&self, ...) -> Result<Schema>;
    async fn infer_stats(&self, ...) -> Result<Statistics>;
    async fn create_physical_plan(&self, ...) -> Result<Arc<dyn ExecutionPlan>>;
}
```

#### Production Sources
- **Streaming**: Kafka, Kinesis, Pulsar, NATS
- **CDC**: Debezium, Maxwell, Canal
- **Real-time**: WebSocket, Server-Sent Events
- **Custom protocols**: gRPC streams, custom TCP
- **Rate limiting**: Backpressure and flow control

### 3. Physical Operators & ExecutionPlan

#### Custom Operators
```rust
pub trait ExecutionPlan: Debug + Send + Sync {
    fn as_any(&self) -> &dyn Any;
    fn schema(&self) -> SchemaRef;
    fn output_partitioning(&self) -> Partitioning;
    fn output_ordering(&self) -> Option<&[PhysicalSortExpr]>;
    fn children(&self) -> Vec<Arc<dyn ExecutionPlan>>;
    fn with_new_children(&self, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>>;
    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream>;
    fn statistics(&self) -> Statistics;
}
```

#### Streaming Operators
- **WindowAggregateExec**: Tumbling, sliding, session windows
- **StreamJoinExec**: Stream-stream and stream-table joins
- **WatermarkExec**: Watermark generation and propagation
- **StatefulOperators**: Maintaining state across batches
- **DedupExec**: Deduplication with time windows

### 4. Query Optimizer Rules

#### Logical Optimization
```rust
pub trait OptimizerRule {
    fn try_optimize(&self, plan: &LogicalPlan, config: &dyn OptimizerConfig) -> Result<Option<LogicalPlan>>;
    fn name(&self) -> &str;
    fn apply_order(&self) -> Option<ApplyOrder>;
}
```

#### Physical Optimization
```rust
pub trait PhysicalOptimizerRule {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>>;
    fn name(&self) -> &str;
    fn schema_check(&self) -> bool;
}
```

#### Custom Rules
- **PushDownWatermark**: Optimize watermark placement
- **StreamingJoinReorder**: Reorder joins for streaming
- **IncrementalAggregateRule**: Convert to incremental aggregation
- **PartitionPruning**: Eliminate unnecessary partitions
- **CostBasedOptimization**: Statistics-driven planning
- **AdaptiveQueryExecution**: Runtime re-optimization

### 5. User-Defined Functions

#### Function Types
```rust
// Scalar functions
pub trait ScalarUDF: Debug + Send + Sync {
    fn as_any(&self) -> &dyn Any;
    fn name(&self) -> &str;
    fn signature(&self) -> &Signature;
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType>;
    fn invoke(&self, args: &[ColumnarValue]) -> Result<ColumnarValue>;
}

// Aggregate functions
pub trait AggregateUDF: Debug + Send + Sync {
    fn as_any(&self) -> &dyn Any;
    fn name(&self) -> &str;
    fn signature(&self) -> &Signature;
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType>;
    fn accumulator(&self, arg: &DataType) -> Result<Box<dyn Accumulator>>;
    fn state_type(&self, return_type: &DataType) -> Result<Vec<DataType>>;
}

// Window functions
pub trait WindowUDF: Debug + Send + Sync {
    fn as_any(&self) -> &dyn Any;
    fn name(&self) -> &str;
    fn signature(&self) -> &Signature;
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType>;
    fn partition_evaluator(&self) -> Box<dyn PartitionEvaluator>;
}

// Table functions
pub trait TableUDF: Debug + Send + Sync {
    fn call(&self, args: &[Expr]) -> Result<Arc<dyn TableProvider>>;
}
```

#### Production Requirements
- **Function registry**: Managing UDF lifecycle
- **Versioning**: Multiple versions of same UDF
- **Security**: Sandboxing and resource limits
- **Performance**: Vectorized implementations
- **State management**: For stateful UDFs

### 6. Session & Execution Context

#### Custom Session Management
```rust
pub struct SessionContext {
    session_id: String,
    session_start_time: DateTime<Utc>,
    config: SessionConfig,
    runtime_env: Arc<RuntimeEnv>,
    state: SessionState,
}

pub struct SessionState {
    catalog_list: Arc<dyn CatalogList>,
    scalar_functions: HashMap<String, Arc<ScalarUDF>>,
    aggregate_functions: HashMap<String, Arc<AggregateUDF>>,
    window_functions: HashMap<String, Arc<WindowUDF>>,
    config: ConfigOptions,
    execution_props: ExecutionProps,
    optimizer: Optimizer,
    physical_optimizer: PhysicalOptimizer,
}
```

#### Requirements
- **Multi-tenancy**: Isolated sessions per user/tenant
- **Resource management**: Memory/CPU limits per session
- **Query cancellation**: Graceful termination
- **Session persistence**: Save/restore session state
- **Audit logging**: Track all operations

### 7. Resource Management & Scheduling

#### Memory Management
```rust
pub struct MemoryPool {
    allocator: Arc<dyn MemoryAllocator>,
    limit: usize,
    used: AtomicUsize,
}
```

#### Task Scheduling
```rust
pub trait TaskScheduler: Send + Sync {
    fn schedule(&self, task: Task) -> BoxFuture<'_, Result<()>>;
    fn cancel(&self, task_id: TaskId) -> Result<()>;
}
```

#### Resource Groups
```rust
pub struct ResourceGroup {
    memory_limit: usize,
    cpu_shares: f64,
    max_concurrent_queries: usize,
    queue_size: usize,
}
```

### 8. Object Store & File Systems

#### Custom Object Store
```rust
#[async_trait]
pub trait ObjectStore: Debug + Send + Sync {
    async fn put(&self, location: &Path, bytes: Bytes) -> Result<()>;
    async fn put_multipart(&self, location: &Path) -> Result<Box<dyn AsyncWrite>>;
    async fn get(&self, location: &Path) -> Result<GetResult>;
    async fn get_range(&self, location: &Path, range: Range<usize>) -> Result<Bytes>;
    async fn head(&self, location: &Path) -> Result<ObjectMeta>;
    async fn delete(&self, location: &Path) -> Result<()>;
    async fn list(&self, prefix: Option<&Path>) -> Result<BoxStream<Result<ObjectMeta>>>;
}
```

#### Requirements
- **Cloud storage**: S3, GCS, Azure Blob Storage
- **Caching layer**: Local cache for hot data
- **Encryption**: At-rest and in-transit
- **Compression**: Automatic compression
- **Retry logic**: Exponential backoff

### 9. Monitoring & Observability

#### Metrics Collection
```rust
pub trait MetricsCollector: Send + Sync {
    fn record_counter(&self, name: &str, value: u64, labels: &[(&str, &str)]);
    fn record_gauge(&self, name: &str, value: f64, labels: &[(&str, &str)]);
    fn record_histogram(&self, name: &str, value: f64, labels: &[(&str, &str)]);
}
```

#### Query Profiling
```rust
pub struct ExecutionPlanVisitor {
    fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> Result<bool>;
    fn post_visit(&mut self, plan: &dyn ExecutionPlan) -> Result<()>;
}
```

## Implementation Plan

### Phase 1: Core Query Engine (Weeks 1-4)
- ✅ Basic CatalogProvider implementation
- ✅ TableProvider for Parquet files
- ✅ Simple SessionContext
- ✅ Basic OptimizerRules
- ✅ MemoryPool implementation

### Phase 2: Streaming Foundation (Weeks 5-8)
- ✅ StreamingTableProvider
- ✅ KafkaSource implementation
- ✅ WatermarkStrategy
- ✅ WindowAggregateExec
- ✅ StateBackend with RocksDB

### Phase 3: Advanced Storage (Weeks 9-12)
- ✅ IcebergTableProvider
- ✅ S3ObjectStore with caching
- ✅ PartitionPruning optimizer
- ✅ StatisticsCollector
- ✅ PredicatePushdown

### Phase 4: ETL & Orchestration (Weeks 13-16)
- ✅ PipelineScheduler
- ✅ DagExecutor
- ✅ IncrementalProcessor
- ✅ DataQualityChecker
- ✅ ErrorHandler with retry

### Phase 5: Production Features (Weeks 17-20)
- ✅ AuthenticationProvider
- ✅ ResourceManager
- ✅ MetricsCollector
- ✅ QueryProfiler
- ✅ ResultCache

## Example Implementation

### Production-Ready Streaming Table Provider
```rust
use datafusion::prelude::*;
use async_trait::async_trait;

pub struct KafkaStreamProvider {
    topic: String,
    schema: SchemaRef,
    watermark: WatermarkStrategy,
    state_backend: Arc<RocksDB>,
    consumer_config: ConsumerConfig,
}

#[async_trait]
impl TableProvider for KafkaStreamProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }
    
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    
    fn table_type(&self) -> TableType {
        TableType::Stream
    }
    
    async fn scan(
        &self,
        _state: &SessionState,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(KafkaStreamExec::new(
            self.topic.clone(),
            self.schema.clone(),
            projection.cloned(),
            filters.to_vec(),
            self.watermark.clone(),
            self.state_backend.clone(),
            limit,
        )))
    }
    
    fn supports_filter_pushdown(
        &self,
        filter: &Expr,
    ) -> Result<TableProviderFilterPushDown> {
        match filter {
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Eq,
                right,
            }) if is_partition_key(left) => {
                Ok(TableProviderFilterPushDown::Exact)
            }
            _ => Ok(TableProviderFilterPushDown::Inexact),
        }
    }
}
```

## Critical Extensions for DFX

### Streaming Extensions
- StreamingTableProvider
- WatermarkStrategy  
- WindowAggregateExec
- StreamJoinExec
- StateBackend (RocksDB)
- CheckpointManager
- EventTimeExtractor
- LateDataHandler

### ETL Extensions
- PipelineScheduler
- DagExecutor
- IncrementalProcessor
- CDC ChangeProcessor
- DataQualityChecker
- TransformationLibrary
- ErrorHandler with retry

### Storage Extensions
- IcebergTableProvider
- DeltaTableProvider
- HudiTableProvider
- GlueCatalogProvider
- HiveMetastoreProvider
- TableMaintenanceOperator (VACUUM, OPTIMIZE)

### Performance Extensions
- CostBasedOptimizer
- AdaptiveQueryExecution
- ResultCacheManager
- PartitionPruner
- StatisticsCollector
- IndexProvider

### Security Extensions
- AuthenticationProvider
- AuthorizationProvider
- RowLevelSecurity
- ColumnMasking
- AuditLogger
- EncryptionManager

## Production Differentiators

What makes DFX production-ready:

1. **Unified Streaming + Batch**: Single engine, not bolted together
2. **First-class Iceberg**: Native support with ACID guarantees
3. **Exactly-once semantics**: For streaming pipelines
4. **Multi-tenant isolation**: Resource groups and quotas
5. **Adaptive execution**: Runtime query re-optimization
6. **Comprehensive monitoring**: Built-in observability
7. **Cloud-native**: S3/GCS/Azure with caching
8. **Python API**: Familiar DataFrame interface
9. **CDC support**: Real-time data ingestion
10. **Data quality**: Built-in validation and monitoring

## Consequences

### Positive
- **Comprehensive platform**: All data workloads in one system
- **Performance**: Leverages DataFusion's optimizations
- **Extensibility**: Clean extension points for custom features
- **Production-ready**: Enterprise features from day one
- **Cloud-native**: Built for modern infrastructure

### Negative
- **Complexity**: Many extension points to implement
- **Maintenance**: Need to track DataFusion API changes
- **Testing**: Complex interactions between extensions
- **Documentation**: Extensive documentation needed

### Risks
- **API stability**: DataFusion APIs may change
- **Performance overhead**: Extensions may impact performance
- **Integration complexity**: Streaming extensions are non-trivial
- **State management**: Distributed state is complex

## Alternatives Considered

### Use DataFusion As-Is
- Pros: No custom code needed
- Cons: Missing streaming, ETL, production features

### Fork DataFusion
- Pros: Complete control over codebase
- Cons: Lose upstream improvements, maintenance burden

### Build From Scratch
- Pros: Perfect fit for requirements
- Cons: Massive development effort, missing optimizations

## References
- [DataFusion Architecture](https://arrow.apache.org/datafusion/contributor-guide/architecture.html)
- [DataFusion Extension APIs](https://docs.rs/datafusion/latest/datafusion/)
- [Apache Arrow](https://arrow.apache.org/)
- [Streaming Systems Book](http://streamingsystems.net/)

## Decision Outcome
We will implement all critical DataFusion extension points systematically, starting with core query engine capabilities and progressively adding streaming, ETL, and production features. This approach allows us to build a comprehensive data platform while maintaining compatibility with the DataFusion ecosystem.