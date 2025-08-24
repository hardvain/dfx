use crate::types::{QueryInfo, QueryState, QueryStats, QuerySummary};
use anyhow::{anyhow, Result};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::task::JoinHandle;
use uuid::Uuid;

/// Manages query lifecycle and tracking
pub struct QueryManager {
    queries: Arc<RwLock<HashMap<Uuid, QueryInfo>>>,
    max_history_size: usize,
    max_concurrent_queries: usize,
}

impl QueryManager {
    /// Create a new QueryManager
    pub fn new() -> Self {
        Self::with_config(1000, 100)
    }

    /// Create a QueryManager with custom configuration
    pub fn with_config(max_history_size: usize, max_concurrent_queries: usize) -> Self {
        Self {
            queries: Arc::new(RwLock::new(HashMap::new())),
            max_history_size,
            max_concurrent_queries,
        }
    }

    /// Register a new query
    pub fn register_query(&self, sql: String, session_id: Option<String>, user_id: Option<String>) -> Result<Uuid> {
        // Check concurrent query limit
        let active_count = self.count_active_queries();
        if active_count >= self.max_concurrent_queries {
            return Err(anyhow!(
                "Maximum concurrent queries ({}) reached",
                self.max_concurrent_queries
            ));
        }

        let mut info = QueryInfo::new(sql);
        info.session_id = session_id;
        info.user_id = user_id;
        let query_id = info.id;

        // Add to tracking
        {
            let mut queries = self.queries.write();
            
            // Clean up old queries if we're at capacity
            if queries.len() >= self.max_history_size {
                self.cleanup_old_queries(&mut queries);
            }
            
            queries.insert(query_id, info);
        }

        Ok(query_id)
    }

    /// Update query state
    pub fn update_state(&self, query_id: Uuid, state: QueryState) -> Result<()> {
        let mut queries = self.queries.write();
        let info = queries
            .get_mut(&query_id)
            .ok_or_else(|| anyhow!("Query {} not found", query_id))?;

        info.state = state.clone();

        match state {
            QueryState::Planning | QueryState::Running => {
                if info.started_at.is_none() {
                    info.started_at = Some(Instant::now());
                }
            }
            QueryState::Completed | QueryState::Failed(_) | QueryState::Cancelled => {
                info.completed_at = Some(Instant::now());
            }
            _ => {}
        }

        Ok(())
    }

    /// Update query statistics
    pub fn update_stats(&self, query_id: Uuid, stats: QueryStats) -> Result<()> {
        let mut queries = self.queries.write();
        let info = queries
            .get_mut(&query_id)
            .ok_or_else(|| anyhow!("Query {} not found", query_id))?;

        info.stats = Some(stats);
        Ok(())
    }

    /// Mark query as failed
    pub fn mark_failed(&self, query_id: Uuid, error: String) -> Result<()> {
        let mut queries = self.queries.write();
        let info = queries
            .get_mut(&query_id)
            .ok_or_else(|| anyhow!("Query {} not found", query_id))?;

        info.state = QueryState::Failed(error.clone());
        info.error = Some(error);
        info.completed_at = Some(Instant::now());
        Ok(())
    }

    /// Cancel a query
    pub fn cancel_query(&self, query_id: Uuid) -> Result<()> {
        self.update_state(query_id, QueryState::Cancelled)
    }

    /// Get query info
    pub fn get_query(&self, query_id: Uuid) -> Option<QueryInfo> {
        self.queries.read().get(&query_id).cloned()
    }

    /// Get query status
    pub fn get_query_status(&self, query_id: Uuid) -> Option<QueryState> {
        self.queries.read().get(&query_id).map(|info| info.state.clone())
    }

    /// List all queries
    pub fn list_queries(&self) -> Vec<QuerySummary> {
        self.queries
            .read()
            .values()
            .map(QuerySummary::from)
            .collect()
    }

    /// List queries for a specific user
    pub fn list_user_queries(&self, user_id: &str) -> Vec<QuerySummary> {
        self.queries
            .read()
            .values()
            .filter(|q| q.user_id.as_deref() == Some(user_id))
            .map(QuerySummary::from)
            .collect()
    }

    /// List queries for a specific session
    pub fn list_session_queries(&self, session_id: &str) -> Vec<QuerySummary> {
        self.queries
            .read()
            .values()
            .filter(|q| q.session_id.as_deref() == Some(session_id))
            .map(QuerySummary::from)
            .collect()
    }

    /// List active queries
    pub fn list_active_queries(&self) -> Vec<QuerySummary> {
        self.queries
            .read()
            .values()
            .filter(|q| matches!(q.state, QueryState::Submitted | QueryState::Planning | QueryState::Running))
            .map(QuerySummary::from)
            .collect()
    }

    /// Count active queries
    pub fn count_active_queries(&self) -> usize {
        self.queries
            .read()
            .values()
            .filter(|q| matches!(q.state, QueryState::Submitted | QueryState::Planning | QueryState::Running))
            .count()
    }

    /// Get recent queries
    pub fn get_recent_queries(&self, limit: usize) -> Vec<QuerySummary> {
        let mut queries: Vec<_> = self.queries
            .read()
            .values()
            .cloned()
            .collect();
        
        // Sort by submission time (most recent first)
        queries.sort_by(|a, b| b.submitted_at.cmp(&a.submitted_at));
        
        queries
            .into_iter()
            .take(limit)
            .map(|q| QuerySummary::from(&q))
            .collect()
    }

    /// Clear completed queries older than the specified duration
    pub fn cleanup_old_queries_with_age(&self, max_age_secs: u64) -> usize {
        let cutoff = Instant::now() - std::time::Duration::from_secs(max_age_secs);
        let mut queries = self.queries.write();
        
        let old_ids: Vec<Uuid> = queries
            .iter()
            .filter(|(_, info)| {
                info.completed_at.map_or(false, |completed| completed < cutoff)
                    && !matches!(info.state, QueryState::Running | QueryState::Planning)
            })
            .map(|(id, _)| *id)
            .collect();

        let count = old_ids.len();
        for id in old_ids {
            queries.remove(&id);
        }
        
        count
    }

    /// Clean up old queries when at capacity
    fn cleanup_old_queries(&self, queries: &mut HashMap<Uuid, QueryInfo>) {
        // Keep only the most recent half when at capacity
        let target_size = self.max_history_size / 2;
        
        let mut all_queries: Vec<_> = queries.iter().map(|(id, info)| (*id, info.clone())).collect();
        all_queries.sort_by(|a, b| b.1.submitted_at.cmp(&a.1.submitted_at));
        
        // Separate running and completed queries
        let (running, completed): (Vec<_>, Vec<_>) = all_queries
            .into_iter()
            .partition(|(_, info)| matches!(info.state, QueryState::Running | QueryState::Planning));
        
        // Keep all running queries and most recent completed ones
        let mut to_keep: Vec<Uuid> = running.into_iter().map(|(id, _)| id).collect();
        to_keep.extend(
            completed
                .into_iter()
                .take(target_size.saturating_sub(to_keep.len()))
                .map(|(id, _)| id)
        );

        queries.retain(|id, _| to_keep.contains(id));
    }

    /// Get statistics about managed queries
    pub fn get_statistics(&self) -> QueryManagerStats {
        let queries = self.queries.read();
        
        let total = queries.len();
        let running = queries
            .values()
            .filter(|q| q.state == QueryState::Running)
            .count();
        let completed = queries
            .values()
            .filter(|q| q.state == QueryState::Completed)
            .count();
        let failed = queries
            .values()
            .filter(|q| matches!(q.state, QueryState::Failed(_)))
            .count();
        let cancelled = queries
            .values()
            .filter(|q| q.state == QueryState::Cancelled)
            .count();

        QueryManagerStats {
            total_queries: total,
            running_queries: running,
            completed_queries: completed,
            failed_queries: failed,
            cancelled_queries: cancelled,
        }
    }
}

impl Default for QueryManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Statistics about the query manager
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryManagerStats {
    pub total_queries: usize,
    pub running_queries: usize,
    pub completed_queries: usize,
    pub failed_queries: usize,
    pub cancelled_queries: usize,
}

/// Handle for async query execution
pub struct QueryHandle {
    pub id: Uuid,
    pub handle: JoinHandle<Result<()>>,
}

impl QueryHandle {
    pub fn new(id: Uuid, handle: JoinHandle<Result<()>>) -> Self {
        Self { id, handle }
    }

    pub async fn cancel(self) -> Result<()> {
        self.handle.abort();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_query_registration() {
        let manager = QueryManager::new();
        
        let query_id = manager.register_query(
            "SELECT * FROM users".to_string(),
            Some("session-123".to_string()),
            Some("user-456".to_string()),
        ).unwrap();

        let info = manager.get_query(query_id).unwrap();
        assert_eq!(info.sql, "SELECT * FROM users");
        assert_eq!(info.state, QueryState::Submitted);
        assert_eq!(info.session_id, Some("session-123".to_string()));
        assert_eq!(info.user_id, Some("user-456".to_string()));
    }

    #[test]
    fn test_concurrent_query_limit() {
        let manager = QueryManager::with_config(100, 2);
        
        // Register two queries (at limit)
        let _q1 = manager.register_query("SELECT 1".to_string(), None, None).unwrap();
        let _q2 = manager.register_query("SELECT 2".to_string(), None, None).unwrap();
        
        // Third query should fail
        let result = manager.register_query("SELECT 3".to_string(), None, None);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Maximum concurrent queries"));
    }

    #[test]
    fn test_query_state_transitions() {
        let manager = QueryManager::new();
        
        let query_id = manager.register_query("SELECT 1".to_string(), None, None).unwrap();
        
        // Update to running
        manager.update_state(query_id, QueryState::Running).unwrap();
        assert_eq!(manager.get_query_status(query_id), Some(QueryState::Running));
        
        // Update to completed
        manager.update_state(query_id, QueryState::Completed).unwrap();
        assert_eq!(manager.get_query_status(query_id), Some(QueryState::Completed));
        
        let info = manager.get_query(query_id).unwrap();
        assert!(info.started_at.is_some());
        assert!(info.completed_at.is_some());
    }
}

use serde::{Deserialize, Serialize};