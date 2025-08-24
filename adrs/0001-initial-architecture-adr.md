# ADR-0001: Initial Architecture for DFX

## Status

Proposed

## Context

We are building DFX, an all-in-one streaming/ETL and query engine that combines batch queries, streaming analytics, and
ETL pipelines. The system needs to handle both real-time and batch workloads efficiently while providing a unified SQL
interface for users.
 
## Decision

### Core Architecture

We will build DFX on top of Apache DataFusion as the core execution engine, extending it with streaming capabilities and
ETL orchestration. The architecture will follow a modular, layered approach with clear separation of concerns.

### System Components

#### 1. Query Engine Layer

- **SQL Parser & Planner**: Extend DataFusion's SQL parser for streaming SQL extensions, supporting temporal queries and
  window functions
- **Execution Engine**: Use DataFusion's vectorized execution with custom physical operators for streaming workloads
- **Query Coordinator**: Implement distributed query planning with task scheduling and resource management

#### 2. Streaming Processing Engine

- **Stream Sources**: Support Kafka, WebSocket, CDC sources, and file watchers
- **Stream Processing**: Implement windowing operations, watermark handling, and stateful processing with RocksDB
- **Stream Sinks**: Output to Kafka, databases, object storage, and real-time dashboards

#### 3. ETL Pipeline Framework

- **Pipeline Definition**: DAG-based orchestration with YAML/JSON configuration and Rust API
- **Transformations**: Built-in transformation library with UDF/UDAF support
- **Scheduling**: Cron-based and event-driven triggers with dependency management

#### 4. Storage & Catalog System

- **Table Formats**: Primary support for Apache Iceberg and Parquet, with potential Delta Lake integration
- **Metadata Catalog**: Schema registry with partition management and statistics
- **Storage Backends**: Support for local filesystem, S3-compatible stores, and tiered storage

#### 5. API & Interfaces

- **SQL Interface**: PostgreSQL wire protocol for compatibility
- **Streaming APIs**: WebSocket and gRPC for real-time data
- **Control Plane**: REST API for pipeline and system management

### Technology Stack

- **Core Engine**: Apache Arrow DataFusion (Rust)
- **Async Runtime**: Tokio
- **Storage**: Apache Arrow, Parquet, Object Store crate
- **Catalog**: PostgreSQL or embedded RocksDB
- **APIs**: Tonic (gRPC), Axum (REST)
- **Serialization**: Arrow Flight, Protocol Buffers

### System Architecture Diagram

```
┌─────────────────────────────────────────────────┐
│                  Client Layer                    │
│  (SQL CLI, JDBC, REST API, Python SDK)          │
└─────────────────┬───────────────────────────────┘
                  │
┌─────────────────▼───────────────────────────────┐
│             Gateway Service                      │
│  (Auth, Routing, Load Balancing)                │
└─────────────────┬───────────────────────────────┘
                  │
┌─────────────────▼───────────────────────────────┐
│           Coordinator Service                    │
│  (Query Planning, Task Scheduling)              │
└────┬────────────────────────────────┬───────────┘
     │                                │
┌────▼──────────┐            ┌───────▼──────────┐
│  Stream       │            │   Batch          │
│  Processor    │            │   Executor       │
│  Workers      │            │   Workers        │
└───────────────┘            └──────────────────┘
     │                                │
┌────▼────────────────────────────────▼───────────┐
│           Storage Layer                         │
│  (Iceberg, Delta, Parquet, Object Storage)     │
└─────────────────────────────────────────────────┘
```

## Implementation Approach

### Phase 1: Foundation (Weeks 1-4)

- Set up Rust project structure with workspace
- Integrate DataFusion as core dependency
- Implement basic SQL query execution
- Create CLI interface
- Establish testing framework

### Phase 2: Batch Query Engine (Weeks 5-8)

- Implement table catalog system
- Add Parquet file reading/writing
- Support basic SQL operations
- Query optimization rules
- Distributed query execution

### Phase 3: Streaming Engine (Weeks 9-14)

- Kafka source/sink integration
- Window operations implementation
- Watermark and late data handling
- Stateful processing with checkpointing
- Stream-table joins

### Phase 4: ETL Framework (Weeks 15-18)

- DAG scheduler implementation
- Pipeline configuration parser
- Built-in transformations library
- Error handling and retry logic
- Monitoring and alerting

### Phase 5: Storage & Catalog (Weeks 19-22)

- Iceberg table format support
- Metadata catalog service
- Partition pruning optimization
- Statistics collection
- Schema evolution

### Phase 6: APIs & Clients (Weeks 23-26)

- PostgreSQL wire protocol
- REST API implementation
- Python client library
- JDBC driver
- Web UI dashboard

### Phase 7: Production Features (Weeks 27-30)

- Authentication & authorization
- Resource management & quotas
- Query caching
- Fault tolerance
- Performance optimization

## Key Design Decisions

### Unified Engine for Batch and Streaming

Instead of maintaining separate engines, we'll use a single execution engine that can handle both batch and streaming
workloads. This reduces complexity and allows for hybrid queries that span both modes.

### DataFusion as Core

DataFusion provides a mature, high-performance SQL engine with excellent Arrow integration. Its extensible architecture
allows us to add streaming capabilities without forking the project.

### Storage Strategy

- Use columnar format (Parquet) for analytics workloads
- Support row format for streaming updates
- Implement tiered storage for cost optimization
- Primary focus on Iceberg for table format due to its superior support for streaming and ACID transactions

### Streaming Architecture

- Use watermarks for handling late data
- Implement exactly-once semantics where possible
- Support both processing time and event time windows
- Use RocksDB for state management to handle large state that doesn't fit in memory

## Performance Targets

- Query latency: <100ms for simple queries
- Streaming throughput: 1M+ rows/sec
- Concurrent queries: 100+
- Storage efficiency: Leverage Parquet compression

## MVP Features

1. SQL query execution on Parquet files
2. Kafka streaming ingestion
3. Basic ETL pipelines
4. REST API for query submission
5. Simple web UI

## Consequences

### Positive

- Unified platform reduces operational complexity
- DataFusion provides battle-tested SQL engine
- Rust ensures memory safety and performance
- Modular architecture allows incremental development
- Compatible with existing tools via PostgreSQL protocol

### Negative

- Significant development effort required
- Need to maintain extensions to DataFusion
- Rust has steeper learning curve than other languages
- Limited ecosystem compared to JVM-based solutions

### Risks

- DataFusion API changes may require refactoring
- Streaming performance may not match specialized engines initially
- State management complexity for large-scale streaming
- Need to build many components from scratch

## Alternatives Considered

### Apache Spark

- Pros: Mature, large ecosystem, proven at scale
- Cons: JVM overhead, complex deployment, not designed for streaming-first

### Apache Flink

- Pros: Excellent streaming support, proven at scale
- Cons: JVM-based, separate batch and streaming APIs, complex operations

### ClickHouse

- Pros: Excellent query performance, built-in streaming
- Cons: Not designed for ETL, limited flexibility, C++ codebase

### Build on Kafka Streams

- Pros: Native Kafka integration, proven streaming
- Cons: JVM-based, limited batch support, not a general query engine

## References

- [Apache DataFusion](https://arrow.apache.org/datafusion/)
- [Apache Arrow](https://arrow.apache.org/)
- [Apache Iceberg](https://iceberg.apache.org/)
- [Streaming SQL Standards](https://www.confluent.io/blog/ksql-streaming-sql-for-apache-kafka/)

## Decision Outcome

We will proceed with building DFX using the architecture described above, starting with Phase 1 to establish the
foundation and progressively adding capabilities based on user needs and feedback.