# DFX-Core Production Gaps and TODOs

## Critical TODOs in Code

### 1. **Catalog Implementations** (High Priority)
- **Glue Catalog** (`src/catalog/glue.rs:54, 77`)
  - AWS SDK integration pending
  - Need to implement `GlueCatalog` struct with `CatalogProvider` and `DfxCatalogProvider`
  
- **Hive Catalog** (`src/catalog/hive.rs:54, 77`)
  - Hive client integration pending
  - Need to implement `HiveCatalog` struct
  
- **Iceberg Catalog** (`src/catalog/iceberg.rs:59, 85`)
  - Iceberg-rust integration pending
  - Need to implement `IcebergCatalog` struct

### 2. **FileSystem Catalog** (Medium Priority)
- **Schema Reading** (`src/catalog/filesystem.rs:416, 435`)
  - Currently returns empty schema - needs actual schema reading from files
  - Important for proper table discovery
  
- **Table Creation** (`src/catalog/filesystem.rs:460`)
  - Actually create table files/directories on disk
  
- **Statistics** (`src/catalog/filesystem.rs:531, 541`)
  - Read statistics from file metadata (e.g., Parquet metadata)
  - Compute and cache statistics for better query planning

### 3. **Memory Catalog** (Low Priority)
- **Statistics Computation** (`src/catalog/memory.rs:424`)
  - Compute statistics from table data for optimization

### 4. **Streaming Components** (High Priority)
- **Streaming Operators** (`src/streaming/operators/window.rs`)
  - ✅ DONE: Implement tumbling window operator
  - ✅ DONE: Implement sliding window operator
  - ✅ DONE: Implement session window operator
  - TODO: Implement keyed stream operations (partition by key)
  
- **State Management** (`src/streaming/state/mod.rs:2`)
  - TODO: Implement state backends (RocksDB, in-memory)
  - TODO: Implement keyed state management
  
- **Watermark System** 
  - ✅ DONE: Core watermark types and configuration
  - ✅ DONE: Watermark generation strategies (BoundedOutOfOrderness, AscendingTimestamps, Periodic)
  - ✅ DONE: Watermark assigner operator
  - ✅ DONE: Watermark propagation through metadata
  - ✅ DONE: Late data handling (Drop strategy)
  - TODO: Implement side output for late data (`src/streaming/watermark/assigner.rs:206`)

## Error Handling Improvements

### 1. **Replace `.unwrap()` and `.expect()` Calls**
Found in:
- `engine.rs:301` - Error in default() should propagate
- `streaming/mock_source.rs:361` - Time conversion
- `query_manager.rs:316-353` - Test code (acceptable)
- `watermark/propagation.rs:41, 55` - Should return Result
- `watermark/assigner.rs:186, 256, 260, 303` - Mutex locks should handle poisoning

### 2. **Proper Error Types**
- Consider using `thiserror` for custom error types
- Add context to errors for better debugging
- Implement error recovery strategies

## Performance Optimizations

### 1. **Streaming**
- Implement batching strategies for better throughput
- Add backpressure handling
- Optimize watermark propagation

### 2. **Catalog Operations**
- Add caching layer for metadata
- Implement lazy loading for large catalogs
- Add connection pooling for external catalogs

## Security Considerations

### 1. **Authentication & Authorization**
- Add authentication for catalog access
- Implement role-based access control
- Add audit logging for sensitive operations

### 2. **Data Protection**
- Implement encryption at rest for state backends
- Add TLS support for network communication
- Sanitize SQL inputs to prevent injection

## Monitoring & Observability

### 1. **Metrics**
- Add Prometheus metrics for:
  - Query latency
  - Watermark lag
  - State size
  - Throughput
  
### 2. **Logging**
- Structured logging with correlation IDs
- Log sampling for high-volume streams
- Debug mode for development

### 3. **Tracing**
- OpenTelemetry integration
- Distributed tracing for streaming pipelines
- Query execution tracing

## Testing Gaps

### 1. **Integration Tests**
- End-to-end streaming pipeline tests
- Fault tolerance tests
- Performance benchmarks

### 2. **Stress Testing**
- High-volume data ingestion
- Long-running streaming jobs
- Memory leak detection

## Configuration Management

### 1. **Runtime Configuration**
- Add configuration hot-reload
- Environment-specific configs
- Feature flags for gradual rollout

### 2. **Resource Management**
- Memory limits for streaming operators
- Thread pool sizing
- Connection pool configuration

## Documentation Needs

### 1. **API Documentation**
- Complete rustdoc for public APIs
- Usage examples for each component
- Migration guides

### 2. **Operational Guides**
- Deployment best practices
- Troubleshooting guide
- Performance tuning guide

## Priority Recommendations

### Immediate (P0)
1. Fix error handling with proper Result types
2. ✅ DONE: Implement streaming window operators (tumbling, sliding, and session windows complete)
3. Complete state management and keyed streams

### Short-term (P1)
1. Implement at least one external catalog (Iceberg recommended)
2. Add basic metrics and monitoring
3. Fix FileSystem catalog schema reading

### Medium-term (P2)
1. Complete all catalog implementations
2. Add comprehensive testing suite
3. Implement security features

### Long-term (P3)
1. Performance optimizations
2. Advanced monitoring and tracing
3. Complete documentation

## Code Quality Improvements

### 1. **Remove Dead Code Warnings**
- `catalog/filesystem.rs:205` - unused field `config`
- `catalog/filesystem.rs:598` - unused field `is_directory`
- `watermark/generator.rs:22` - unused field `column_name`
- `watermark/generator.rs:34` - unused method `get_column_index`

### 2. **Add Missing Derives**
- Add `Debug` to more structs for better debugging
- Add `Clone` where appropriate
- Consider `Serialize`/`Deserialize` for configuration structs

## Production Readiness Checklist

- [ ] All TODOs addressed or documented
- [ ] Error handling using Result types
- [ ] Comprehensive test coverage (>80%)
- [ ] Performance benchmarks established
- [ ] Security review completed
- [ ] Monitoring and alerting configured
- [ ] Documentation complete
- [ ] Deployment automation ready
- [ ] Rollback procedures defined
- [ ] SLA requirements met