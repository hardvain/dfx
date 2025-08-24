# DFX - DataFusion eXtended

A high-performance, unified query engine for batch and streaming data processing built on Apache DataFusion.

## Quick Start

### Build from Source

```bash
cargo build --release
```

### Basic Usage

#### Query a Parquet file
```bash
# Simple query
dfx query "SELECT COUNT(*) FROM data" --file data.parquet

# With custom table name
dfx query "SELECT * FROM sales WHERE amount > 100" --file sales.parquet --table sales

# Output as JSON
dfx query "SELECT * FROM data LIMIT 10" --file data.parquet --output json
```

#### Interactive REPL
```bash
# Start REPL
dfx repl

# Or with preloaded files
dfx repl --file sales.parquet --file customers.parquet
```

In the REPL:
```sql
dfx> LOAD data.parquet AS sales
✓ Loaded data.parquet as sales

dfx> SELECT product, SUM(amount) as total 
     FROM sales 
     GROUP BY product 
     ORDER BY total DESC
     
dfx> SHOW TABLES

dfx> DESCRIBE sales
```

#### View Schema
```bash
dfx schema data.parquet
```

## Features

- ✅ **SQL Query Engine** - Full SQL support via DataFusion
- ✅ **Production-Ready Results** - Returns Arrow RecordBatches, not strings
- ✅ **Multiple Output Formats** - Table (pretty-print), JSON, or Arrow format
- ✅ **Streaming Support** - Handles large result sets efficiently
- ✅ **Interactive REPL** - Explore data interactively
- ✅ **File Format Support** - Parquet and CSV files

## Architecture

DFX uses a production-ready architecture with proper separation of concerns:

- **dfx-core**: Core engine with DataFusion integration
  - Returns `QueryOutput` enum with streaming or materialized results
  - Proper Arrow-based data handling
  - Query statistics and metadata

- **dfx-cli**: Command-line interface
  - Interactive REPL with syntax highlighting
  - Multiple output formats
  - Progress indicators for long operations

## Query Output Types

Unlike toy implementations that return strings, DFX returns proper typed results:

```rust
pub enum QueryOutput {
    // For streaming large results
    Stream {
        schema: SchemaRef,
        stream: SendableRecordBatchStream,
        stats: QueryStats,
    },
    // For materialized small results  
    Batches {
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        stats: QueryStats,
    },
    // For REST APIs
    Json {
        response: QueryResponse,
    },
}
```

## Development

### Project Structure
```
dfx/
├── dfx-core/       # Core execution engine
├── dfx-cli/        # CLI interface
└── adrs/           # Architecture Decision Records
```

### Running Tests
```bash
cargo test
```

### Building Documentation
```bash
cargo doc --open
```

## Roadmap

- [x] Basic SQL execution on Parquet files
- [x] Interactive REPL
- [x] Production-ready return types
- [ ] S3/Cloud storage support
- [ ] Streaming data sources (Kafka)
- [ ] Python bindings
- [ ] REST API server
- [ ] Iceberg table format
- [ ] ETL pipeline support

## License

Apache-2.0