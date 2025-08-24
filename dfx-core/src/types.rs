use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::physical_plan::SendableRecordBatchStream;
use serde::{Deserialize, Serialize};
use std::time::Instant;
use uuid::Uuid;

/// Production-ready query output formats
pub enum QueryOutput {
    /// For streaming large results
    Stream {
        schema: SchemaRef,
        stream: SendableRecordBatchStream,
        stats: QueryStats,
    },
    /// For materialized small results
    Batches {
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        stats: QueryStats,
    },
    /// For REST APIs and simple clients
    Json {
        response: QueryResponse,
    },
}

/// Query execution statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryStats {
    pub query_id: String,
    pub rows_produced: Option<usize>,
    pub bytes_scanned: Option<usize>,
    pub execution_time_ms: u64,
    pub planning_time_ms: u64,
}

impl Default for QueryStats {
    fn default() -> Self {
        Self {
            query_id: Uuid::new_v4().to_string(),
            rows_produced: None,
            bytes_scanned: None,
            execution_time_ms: 0,
            planning_time_ms: 0,
        }
    }
}

/// JSON-serializable query response for REST APIs
#[derive(Debug, Serialize, Deserialize)]
pub struct QueryResponse {
    pub metadata: QueryMetadata,
    pub schema: SchemaInfo,
    pub data: Vec<serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueryMetadata {
    pub query_id: String,
    pub status: String,
    pub rows_returned: usize,
    pub execution_time_ms: u64,
    pub warnings: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SchemaInfo {
    pub columns: Vec<ColumnInfo>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

/// Options for query execution
#[derive(Debug, Clone)]
pub struct ExecuteOptions {
    /// Maximum result size before switching to streaming (in bytes)
    pub streaming_threshold: usize,
    /// Preferred output format
    pub preferred_format: Option<OutputFormat>,
    /// Query timeout
    pub timeout_secs: Option<u64>,
}

impl Default for ExecuteOptions {
    fn default() -> Self {
        Self {
            streaming_threshold: 100_000_000, // 100MB
            preferred_format: None,
            timeout_secs: None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum OutputFormat {
    Arrow,
    Json,
    Streaming,
}

/// Query state for tracking
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum QueryState {
    Submitted,
    Planning,
    Running,
    Completed,
    Failed(String),
    Cancelled,
}

/// Information about a query for tracking
#[derive(Debug, Clone)]
pub struct QueryInfo {
    pub id: Uuid,
    pub sql: String,
    pub state: QueryState,
    pub submitted_at: Instant,
    pub started_at: Option<Instant>,
    pub completed_at: Option<Instant>,
    pub stats: Option<QueryStats>,
    pub error: Option<String>,
    pub session_id: Option<String>,
    pub user_id: Option<String>,
}

impl QueryInfo {
    pub fn new(sql: String) -> Self {
        Self {
            id: Uuid::new_v4(),
            sql,
            state: QueryState::Submitted,
            submitted_at: Instant::now(),
            started_at: None,
            completed_at: None,
            stats: None,
            error: None,
            session_id: None,
            user_id: None,
        }
    }

    pub fn elapsed(&self) -> std::time::Duration {
        match self.completed_at {
            Some(completed) => completed - self.submitted_at,
            None => Instant::now() - self.submitted_at,
        }
    }

    pub fn execution_time(&self) -> Option<std::time::Duration> {
        match (self.started_at, self.completed_at) {
            (Some(started), Some(completed)) => Some(completed - started),
            (Some(started), None) if self.state == QueryState::Running => {
                Some(Instant::now() - started)
            }
            _ => None,
        }
    }
}

/// Summary of a query for listing
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuerySummary {
    pub id: String,
    pub sql: String,
    pub state: String,
    pub submitted_at: u64, // Unix timestamp
    pub elapsed_ms: u64,
    pub rows_produced: Option<usize>,
}

impl From<&QueryInfo> for QuerySummary {
    fn from(info: &QueryInfo) -> Self {
        Self {
            id: info.id.to_string(),
            sql: info.sql.clone(),
            state: format!("{:?}", info.state),
            submitted_at: info.submitted_at.elapsed().as_secs(),
            elapsed_ms: info.elapsed().as_millis() as u64,
            rows_produced: info.stats.as_ref().and_then(|s| s.rows_produced),
        }
    }
}