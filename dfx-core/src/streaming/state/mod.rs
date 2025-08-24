use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use arrow::array::ArrayRef;
use arrow::record_batch::RecordBatch;
use datafusion::error::Result;

/// State backend trait for different storage implementations
pub trait StateBackend: Send + Sync {
    /// Get value for a key
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    
    /// Set value for a key
    fn put(&self, key: &[u8], value: &[u8]) -> Result<()>;
    
    /// Delete a key
    fn delete(&self, key: &[u8]) -> Result<()>;
    
    /// Clear all state
    fn clear(&self) -> Result<()>;
}

/// In-memory state backend implementation
#[derive(Debug, Clone)]
pub struct InMemoryStateBackend {
    data: Arc<RwLock<HashMap<Vec<u8>, Vec<u8>>>>,
}

impl Default for InMemoryStateBackend {
    fn default() -> Self {
        Self {
            data: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl StateBackend for InMemoryStateBackend {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let data = self.data.read().unwrap();
        Ok(data.get(key).cloned())
    }
    
    fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut data = self.data.write().unwrap();
        data.insert(key.to_vec(), value.to_vec());
        Ok(())
    }
    
    fn delete(&self, key: &[u8]) -> Result<()> {
        let mut data = self.data.write().unwrap();
        data.remove(key);
        Ok(())
    }
    
    fn clear(&self) -> Result<()> {
        let mut data = self.data.write().unwrap();
        data.clear();
        Ok(())
    }
}

/// Keyed state for stateful stream processing
pub struct KeyedState {
    backend: Arc<dyn StateBackend>,
    namespace: String,
}

impl KeyedState {
    /// Create new keyed state with a backend
    pub fn new(backend: Arc<dyn StateBackend>, namespace: String) -> Self {
        Self { backend, namespace }
    }
    
    /// Create a key with namespace prefix
    fn make_key(&self, key: &str) -> Vec<u8> {
        format!("{}:{}", self.namespace, key).into_bytes()
    }
    
    /// Get value for a key
    pub fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.backend.get(&self.make_key(key))
    }
    
    /// Set value for a key
    pub fn put(&self, key: &str, value: &[u8]) -> Result<()> {
        self.backend.put(&self.make_key(key), value)
    }
    
    /// Delete a key
    pub fn delete(&self, key: &str) -> Result<()> {
        self.backend.delete(&self.make_key(key))
    }
}

/// Extract key from a record batch for keyed operations
pub fn extract_key(batch: &RecordBatch, key_columns: &[usize]) -> Result<Vec<u8>> {
    let mut key_parts = Vec::new();
    
    for &col_idx in key_columns {
        let column = batch.column(col_idx);
        // Convert column values to bytes for key
        // This is a simplified version - production would handle all data types
        let bytes = format!("{:?}", column).into_bytes();
        key_parts.extend_from_slice(&bytes);
    }
    
    Ok(key_parts)
}

/// State manager for coordinating state across operators
pub struct StateManager {
    backends: HashMap<String, Arc<dyn StateBackend>>,
}

impl Default for StateManager {
    fn default() -> Self {
        let mut backends = HashMap::new();
        backends.insert(
            "memory".to_string(),
            Arc::new(InMemoryStateBackend::default()) as Arc<dyn StateBackend>,
        );
        
        Self { backends }
    }
}

impl StateManager {
    /// Get or create a state backend
    pub fn get_backend(&self, name: &str) -> Arc<dyn StateBackend> {
        self.backends
            .get(name)
            .cloned()
            .unwrap_or_else(|| Arc::new(InMemoryStateBackend::default()))
    }
    
    /// Create keyed state for an operator
    pub fn create_keyed_state(&self, operator_id: &str, backend_name: &str) -> KeyedState {
        let backend = self.get_backend(backend_name);
        KeyedState::new(backend, operator_id.to_string())
    }
}