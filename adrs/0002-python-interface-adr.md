# ADR-0002: Python Client Interface for DFX

## Status
Proposed

## Context
DFX needs a user-friendly API for data scientists and engineers who primarily work in Python. While the core engine is built in Rust for performance and safety, we need to provide an intuitive Python interface that supports all three workload types: batch queries, streaming processing, and ETL pipelines.

The Python ecosystem is the de facto standard for data analysis and machine learning, making it essential to provide first-class Python support. However, we want to maintain a clear separation between the execution engine (Rust) and the client interface (Python).

## Decision

### Architecture Principle
The Rust engine is the complete, self-contained system that handles all execution, storage, and processing. Python is a thin client layer that sends requests to the Rust engine and receives results. **No business logic or execution happens in Python**.

### System Architecture
```
┌─────────────────────────────────────────────────────┐
│                Python Client Layer                   │
│         (Thin wrapper, no business logic)           │
│  • DataFrame API for ergonomics                     │
│  • Serializes requests to Rust engine               │
│  • Deserializes results from Arrow format           │
└──────────────────┬──────────────────────────────────┘
                   │
            Arrow Flight / gRPC
                   │
┌──────────────────▼──────────────────────────────────┐
│            Rust Engine (DFX Core)                   │
│         (All business logic lives here)             │
├──────────────────────────────────────────────────────┤
│  • SQL Parser & Planner (DataFusion)                │
│  • Query Optimization                               │
│  • Execution Engine (Batch & Streaming)             │
│  • Storage Layer (Parquet, Iceberg)                 │
│  • Catalog Management                               │
│  • Pipeline Orchestration                           │
│  • State Management (RocksDB)                       │
│  • Resource Management                              │
└──────────────────────────────────────────────────────┘
```

### Communication Protocol
- **Arrow Flight**: Primary protocol for data transfer (zero-copy)
- **gRPC**: Control plane operations (job management, metadata)
- **REST**: Optional for simple operations

### Python API Design

#### 1. Batch Query API
```python
from dfx import DfxClient

# Connect to DFX
client = DfxClient("localhost:8080")

# SQL Query
df = client.sql("""
    SELECT customer_id, SUM(amount) as total
    FROM orders
    WHERE date >= '2024-01-01'
    GROUP BY customer_id
""")

# DataFrame-style operations
df = (client.table("orders")
    .filter("date >= '2024-01-01'")
    .group_by("customer_id")
    .agg({"amount": "sum"})
    .alias({"sum_amount": "total"})
)

# Execute and get results
results = df.collect()  # Returns Arrow Table
pdf = df.to_pandas()    # Convert to Pandas DataFrame
```

#### 2. Streaming API
```python
from dfx import DfxClient, Window

client = DfxClient("localhost:8080")

# Create a streaming source
stream = client.stream_source(
    "kafka",
    topic="orders",
    bootstrap_servers="localhost:9092",
    format="json",
    watermark=("event_time", "1 minute")
)

# Define streaming computation
live_aggregates = (stream
    .filter("amount > 0")
    .window(
        Window.tumbling("5 minutes", on="event_time"),
        group_by=["customer_id"],
        agg={
            "amount": "sum",
            "order_id": "count"
        }
    )
)

# Subscribe to results
for batch in live_aggregates.subscribe():
    print(f"Window result: {batch.to_pandas()}")

# Write stream to sink
live_aggregates.write_stream(
    "kafka",
    topic="processed_orders",
    format="avro"
)
```

#### 3. ETL Pipeline API
```python
from dfx import DfxClient, Pipeline, Schedule
from datetime import datetime, timedelta

client = DfxClient("localhost:8080")

# Define pipeline using builder pattern
pipeline = Pipeline("customer_daily_summary")

# Add sources
raw_orders = pipeline.source(
    "s3",
    bucket="data-lake",
    prefix=f"orders/{datetime.now().strftime('%Y-%m-%d')}/",
    format="parquet"
)

customers = pipeline.source(
    "postgres",
    host="db.example.com",
    database="prod",
    query="SELECT * FROM customers WHERE active = true"
)

# Define transformations
clean_orders = (raw_orders
    .filter("amount > 0 AND amount < 1000000")
    .drop_nulls(["customer_id", "amount"])
    .cast({
        "amount": "decimal(10,2)",
        "order_date": "timestamp"
    })
    .add_column("processing_time", datetime.now())
)

# Join and aggregate
summary = (clean_orders
    .join(customers, on="customer_id")
    .group_by(["customer_id", "customer_name", "segment"])
    .agg({
        "amount": ["sum", "avg", "count"],
        "order_id": "count_distinct"
    })
    .with_column("report_date", datetime.now().date())
)

# Add data quality checks
summary.add_quality_check(
    "amount_sum > 0",
    on_fail="skip"
)

# Define sink
summary.write(
    "iceberg",
    table="analytics.customer_daily_summary",
    mode="append",
    partition_by=["report_date"]
)

# Schedule and deploy
pipeline.schedule(
    Schedule.daily(hour=2, minute=0),
    retries=3,
    retry_delay=timedelta(minutes=5)
)

# Deploy pipeline to Rust engine
client.deploy_pipeline(pipeline)
```

## Implementation Details

### Python Client Structure
```
dfx-python/
├── dfx/
│   ├── __init__.py
│   ├── client.py        # Main DfxClient class
│   ├── dataframe.py     # DataFrame operations
│   ├── streaming.py     # Streaming APIs
│   ├── pipeline.py      # ETL Pipeline builder
│   ├── catalog.py       # Catalog operations
│   ├── functions.py     # UDF/UDAF support
│   └── types.py         # Type definitions
├── dfx/backends/
│   ├── arrow_flight.py  # Arrow Flight protocol
│   ├── rest.py          # REST API backend
│   └── grpc.py          # gRPC backend
└── tests/
```

### Core Client Implementation
```python
class DfxClient:
    """Thin client that sends all operations to Rust engine"""
    
    def __init__(self, host: str = "localhost", port: int = 9000):
        # Connect to Rust engine via Arrow Flight
        self.flight_client = flight.FlightClient(f"grpc://{host}:{port}")
        self.grpc_channel = grpc.insecure_channel(f"{host}:9001")
        self.control_stub = DfxControlStub(self.grpc_channel)
    
    def sql(self, query: str) -> 'DataFrame':
        """Send SQL to Rust engine for execution"""
        request = {
            "type": "sql",
            "query": query
        }
        
        # Send to Rust engine
        ticket = self._submit_request(request)
        
        # Return lazy DataFrame that will fetch from Rust
        return DataFrame(self, ticket)
    
    def _submit_request(self, request: dict) -> flight.Ticket:
        """Submit any request to Rust engine"""
        cmd = pa.flight.FlightDescriptor.for_command(
            json.dumps(request).encode()
        )
        
        # Get execution ticket from Rust
        flight_info = self.flight_client.get_flight_info(cmd)
        return flight_info.endpoints[0].ticket
```

### Lazy DataFrame Implementation
```python
class DataFrame:
    """Lazy DataFrame - all ops are sent to Rust"""
    
    def __init__(self, client: DfxClient, ticket: flight.Ticket):
        self.client = client
        self.ticket = ticket
        self.operations = []  # Queue operations
    
    def filter(self, predicate: str) -> 'DataFrame':
        """Add filter operation - executed in Rust"""
        self.operations.append({
            "type": "filter",
            "predicate": predicate
        })
        return self
    
    def collect(self) -> pa.Table:
        """Trigger execution in Rust and fetch results"""
        if self.operations:
            request = {
                "ticket": self.ticket,
                "operations": self.operations
            }
            self.ticket = self.client._submit_request(request)
        
        # Fetch results from Rust via Arrow Flight
        reader = self.client.flight_client.do_get(self.ticket)
        return reader.read_all()
```

## Data Flow Example

### Request Flow
1. **Python Client Request**
   ```python
   result = (client.table("orders")
       .filter("amount > 100")
       .group_by(["customer_id"])
       .agg({"amount": "sum"})
       .collect())
   ```

2. **Python Serializes to Rust**
   ```python
   request = {
       "type": "query",
       "table": "orders",
       "operations": [
           {"type": "filter", "predicate": "amount > 100"},
           {"type": "group_by", "columns": ["customer_id"]},
           {"type": "aggregate", "exprs": {"amount": "sum"}}
       ]
   }
   ```

3. **Rust Engine Executes**
   - Builds logical plan
   - Optimizes query
   - Executes physical plan
   - Streams results back

4. **Python Receives Results**
   ```python
   arrow_table = reader.read_all()  # Zero-copy Arrow data
   df = arrow_table.to_pandas()     # Optional conversion
   ```

## Division of Responsibilities

### Rust Engine (All Business Logic)
- ✅ SQL parsing and planning
- ✅ Query optimization
- ✅ Physical execution
- ✅ Storage layer (Parquet, Iceberg)
- ✅ Streaming engine
- ✅ ETL orchestration
- ✅ State management
- ✅ Catalog management
- ✅ Resource management
- ✅ All computation

### Python Client (Just API)
- ✅ API ergonomics (method chaining)
- ✅ Request serialization
- ✅ Result deserialization
- ✅ Optional Pandas conversion
- ❌ No execution logic
- ❌ No data processing
- ❌ No state management
- ❌ No business logic

## Advanced Features

### Custom UDFs
```python
from dfx import udf, udaf

@udf(return_type="float")
def calculate_score(amount: float, recency: int) -> float:
    """UDF is registered with Rust engine, executed there"""
    return amount * np.exp(-recency / 30)

# Use in queries - execution happens in Rust
result = (client.table("orders")
    .with_column("score", calculate_score("amount", "days_since_order"))
)
```

### Session Management
```python
# Create session with configuration
session = client.session(
    memory_limit="8GB",
    parallelism=16,
    timeout="5 minutes"
)

# Register temporary views (stored in Rust)
session.create_temp_view(
    "high_value_customers",
    session.sql("SELECT * FROM customers WHERE lifetime_value > 10000")
)
```

### Unified API - Mode Switching
```python
from dfx import DfxClient, Mode

# Same table, different modes
orders = client.table("orders")

# Batch mode
historical = orders.mode(Mode.BATCH).filter("date < '2024-01-01'").collect()

# Streaming mode
live = orders.mode(Mode.STREAMING).filter("date >= '2024-01-01'")
for batch in live.subscribe():
    process_batch(batch)
```

## Consequences

### Positive
- **Clear separation of concerns**: Rust owns all complexity
- **Performance**: All heavy lifting in compiled Rust code
- **Zero-copy data transfer**: Arrow Flight provides efficient data movement
- **Language agnostic**: Same protocol can support Java, Go, JS clients
- **Maintainability**: Business logic in one place (Rust)
- **Familiar API**: DataFrame-style operations familiar to Python users
- **Type safety**: Python type hints with runtime validation

### Negative
- **Network overhead**: All operations require RPC to Rust engine
- **Limited offline capability**: Python client requires running Rust engine
- **Debugging complexity**: Errors may occur in Rust but surface in Python
- **Development overhead**: Need to maintain protocol between Python and Rust

### Risks
- **Protocol evolution**: Changes to communication protocol need coordination
- **Feature parity**: Python API must keep pace with Rust engine capabilities
- **Error handling**: Need clear error propagation from Rust to Python
- **Performance perception**: Users might blame Python for Rust engine slowness

## Alternatives Considered

### Embedded Rust in Python (PyO3)
- Pros: No network overhead, single process
- Cons: Complex packaging, GIL limitations, harder debugging

### Pure Python Implementation
- Pros: Easier development, no cross-language complexity
- Cons: Poor performance, duplicate implementation, maintenance burden

### REST-only API
- Pros: Simple protocol, easy debugging
- Cons: Inefficient for large data transfer, higher latency

### Direct DataFusion Python Bindings
- Pros: Direct access to DataFusion
- Cons: Doesn't include our streaming/ETL extensions, complex bindings

## Migration Strategy

1. **Phase 1**: Implement core client with batch query support
2. **Phase 2**: Add streaming API
3. **Phase 3**: Add ETL pipeline API  
4. **Phase 4**: Add advanced features (UDFs, sessions)

## References
- [Apache Arrow Flight](https://arrow.apache.org/docs/format/Flight.html)
- [gRPC Python](https://grpc.io/docs/languages/python/)
- [PyArrow Documentation](https://arrow.apache.org/docs/python/)

## Decision Outcome
We will implement a thin Python client that communicates with the Rust engine via Arrow Flight for data transfer and gRPC for control operations. This provides a familiar, ergonomic API for Python users while maintaining all business logic and execution in the performant Rust engine.