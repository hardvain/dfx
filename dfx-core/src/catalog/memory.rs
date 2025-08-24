//! In-memory catalog implementation
//! 
//! This module provides an in-memory catalog for testing and development:
//! - Extension trait for SessionContext
//! - CatalogProvider implementation
//! - Temporary table storage

use crate::catalog::provider::{
    CatalogConfig, CatalogProvider as DfxCatalogProvider, DatabaseInfo, TableMetadata, TableStats, TableType,
};
use crate::catalog::types::CatalogType;
use anyhow::Result;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use parking_lot::RwLock;
use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

// ============================================================================
// Extension Trait
// ============================================================================

/// Extension trait for in-memory catalog operations on SessionContext
#[async_trait]
pub trait MemoryCatalogExt {
    /// Create an in-memory database/schema
    async fn create_memory_database(&self, name: &str) -> Result<()>;
    
    /// Create an in-memory table from Arrow data
    async fn register_memory_table(
        &self,
        name: &str,
        data: Vec<arrow::array::RecordBatch>,
    ) -> Result<()>;
    
    /// Create an empty in-memory table with schema
    async fn create_empty_memory_table(
        &self,
        name: &str,
        schema: SchemaRef,
    ) -> Result<()>;
}

// ============================================================================
// Extension Implementation  
// ============================================================================

#[async_trait]
impl MemoryCatalogExt for SessionContext {
    async fn create_memory_database(&self, name: &str) -> Result<()> {
        use datafusion::catalog::MemorySchemaProvider;
        
        let schema = Arc::new(MemorySchemaProvider::new());
        self.register_catalog(
            name,
            Arc::new(MemoryCatalogProvider::new()),
        );
        
        if let Some(catalog) = self.catalog(name) {
            catalog.register_schema("default", schema)?;
        }
        
        Ok(())
    }
    
    async fn register_memory_table(
        &self,
        name: &str,
        data: Vec<arrow::array::RecordBatch>,
    ) -> Result<()> {
        use datafusion::datasource::MemTable;
        
        if data.is_empty() {
            return Err(anyhow::anyhow!("Cannot create table from empty data"));
        }
        
        let schema = data[0].schema();
        let table = MemTable::try_new(schema, vec![data])?;
        
        self.register_table(name, Arc::new(table))?;
        Ok(())
    }
    
    async fn create_empty_memory_table(
        &self,
        name: &str,
        schema: SchemaRef,
    ) -> Result<()> {
        use datafusion::datasource::MemTable;
        
        let table = MemTable::try_new(schema, vec![])?;
        self.register_table(name, Arc::new(table))?;
        Ok(())
    }
}

// ============================================================================
// Catalog Provider Implementation
// ============================================================================

/// In-memory catalog implementation for testing and development
#[derive(Debug)]
pub struct InMemoryCatalog {
    #[allow(dead_code)]
    config: CatalogConfig,
    schemas: Arc<RwLock<HashMap<String, Arc<dyn SchemaProvider>>>>,
    /// Track table metadata separately since MemorySchemaProvider doesn't store it
    table_metadata: Arc<RwLock<HashMap<String, HashMap<String, TableMetadata>>>>,
}

impl InMemoryCatalog {
    pub fn new(config: CatalogConfig) -> Self {
        Self {
            config,
            schemas: Arc::new(RwLock::new(HashMap::new())),
            table_metadata: Arc::new(RwLock::new(HashMap::new())),
        }
    }
    
    /// Helper to store table metadata
    fn store_table_metadata(&self, schema: &str, table: &str, metadata: TableMetadata) {
        let mut meta_map = self.table_metadata.write();
        meta_map
            .entry(schema.to_string())
            .or_insert_with(HashMap::new)
            .insert(table.to_string(), metadata);
    }
    
    /// Helper to get table metadata
    fn get_stored_table_metadata(&self, schema: &str, table: &str) -> Option<TableMetadata> {
        self.table_metadata
            .read()
            .get(schema)?
            .get(table)
            .cloned()
    }
}

/// Simple in-memory catalog provider for DataFusion
#[derive(Debug)]
struct MemoryCatalogProvider {
    schemas: Arc<RwLock<HashMap<String, Arc<dyn SchemaProvider>>>>,
}

impl MemoryCatalogProvider {
    fn new() -> Self {
        Self {
            schemas: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl CatalogProvider for MemoryCatalogProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema_names(&self) -> Vec<String> {
        self.schemas.read().keys().cloned().collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schemas.read().get(name).cloned()
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> datafusion::error::Result<Option<Arc<dyn SchemaProvider>>> {
        Ok(self.schemas.write().insert(name.to_string(), schema))
    }

    fn deregister_schema(
        &self,
        name: &str,
        _cascade: bool,
    ) -> datafusion::error::Result<Option<Arc<dyn SchemaProvider>>> {
        Ok(self.schemas.write().remove(name))
    }
}

// ============================================================================
// DataFusion CatalogProvider Implementation
// ============================================================================

impl CatalogProvider for InMemoryCatalog {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema_names(&self) -> Vec<String> {
        self.schemas.read().keys().cloned().collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schemas.read().get(name).cloned()
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> datafusion::error::Result<Option<Arc<dyn SchemaProvider>>> {
        Ok(self.schemas.write().insert(name.to_string(), schema))
    }

    fn deregister_schema(
        &self,
        name: &str,
        _cascade: bool,
    ) -> datafusion::error::Result<Option<Arc<dyn SchemaProvider>>> {
        // Also clean up metadata
        self.table_metadata.write().remove(name);
        Ok(self.schemas.write().remove(name))
    }
}

// ============================================================================
// DFX CatalogProvider Implementation
// ============================================================================

#[async_trait]
impl DfxCatalogProvider for InMemoryCatalog {
    fn catalog_type(&self) -> CatalogType {
        CatalogType::InMemory
    }

    async fn list_databases(&self) -> Result<Vec<DatabaseInfo>> {
        let schemas = self.schema_names();
        Ok(schemas
            .into_iter()
            .map(|name| DatabaseInfo {
                name,
                owner: None,
                location: None,
                properties: HashMap::new(),
            })
            .collect())
    }

    async fn get_database(&self, name: &str) -> Result<Option<DatabaseInfo>> {
        if self.schemas.read().contains_key(name) {
            Ok(Some(DatabaseInfo {
                name: name.to_string(),
                owner: None,
                location: None,
                properties: HashMap::new(),
            }))
        } else {
            Ok(None)
        }
    }

    async fn create_database(
        &self,
        name: &str,
        _properties: HashMap<String, String>,
    ) -> Result<()> {
        use datafusion::catalog::MemorySchemaProvider;
        
        let schema = Arc::new(MemorySchemaProvider::new());
        self.register_schema(name, schema)?;
        Ok(())
    }

    async fn drop_database(&self, name: &str, _cascade: bool) -> Result<()> {
        self.deregister_schema(name, _cascade)?;
        Ok(())
    }

    async fn list_tables_with_metadata(&self, schema: &str) -> Result<Vec<TableMetadata>> {
        let mut tables = Vec::new();
        
        if let Some(schema_provider) = self.schema(schema) {
            for table_name in schema_provider.table_names() {
                // Try to get stored metadata first
                if let Some(metadata) = self.get_stored_table_metadata(schema, &table_name) {
                    tables.push(metadata);
                } else if let Ok(Some(table)) = schema_provider.table(&table_name).await {
                    // Fallback to creating metadata from table
                    tables.push(TableMetadata {
                        name: table_name,
                        schema: table.schema(),
                        location: None,
                        table_type: TableType::Managed,
                        properties: HashMap::new(),
                        stats: None,
                    });
                }
            }
        }
        
        Ok(tables)
    }

    async fn get_table_metadata(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Option<TableMetadata>> {
        // Try stored metadata first
        if let Some(metadata) = self.get_stored_table_metadata(schema, table) {
            return Ok(Some(metadata));
        }
        
        // Fallback to schema provider
        if let Some(schema_provider) = self.schema(schema) {
            if let Ok(Some(table_provider)) = schema_provider.table(table).await {
                Ok(Some(TableMetadata {
                    name: table.to_string(),
                    schema: table_provider.schema(),
                    location: None,
                    table_type: TableType::Managed,
                    properties: HashMap::new(),
                    stats: None,
                }))
            } else {
                Ok(None)
            }
        } else {
            Ok(None)
        }
    }

    async fn create_table(
        &self,
        schema: &str,
        table: &str,
        table_schema: SchemaRef,
        _location: Option<String>,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        use datafusion::datasource::MemTable;
        
        if let Some(schema_provider) = self.schema(schema) {
            let mem_table = MemTable::try_new(table_schema.clone(), vec![])?;
            schema_provider.register_table(table.to_string(), Arc::new(mem_table))?;
            
            // Store metadata
            self.store_table_metadata(
                schema,
                table,
                TableMetadata {
                    name: table.to_string(),
                    schema: table_schema,
                    location: None,
                    table_type: TableType::Managed,
                    properties,
                    stats: None,
                },
            );
        } else {
            anyhow::bail!("Schema {} not found", schema);
        }
        Ok(())
    }

    async fn drop_table(&self, schema: &str, table: &str, _if_exists: bool) -> Result<()> {
        if let Some(schema_provider) = self.schema(schema) {
            schema_provider.deregister_table(table)?;
            
            // Remove metadata
            if let Some(schema_meta) = self.table_metadata.write().get_mut(schema) {
                schema_meta.remove(table);
            }
        }
        Ok(())
    }

    async fn rename_table(
        &self,
        schema: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<()> {
        if let Some(schema_provider) = self.schema(schema) {
            if let Some(table) = schema_provider.deregister_table(old_name)? {
                schema_provider.register_table(new_name.to_string(), table)?;
                
                // Update metadata
                if let Some(schema_meta) = self.table_metadata.write().get_mut(schema) {
                    if let Some(mut metadata) = schema_meta.remove(old_name) {
                        metadata.name = new_name.to_string();
                        schema_meta.insert(new_name.to_string(), metadata);
                    }
                }
            }
        }
        Ok(())
    }

    async fn refresh_table(&self, _schema: &str, _table: &str) -> Result<()> {
        // No-op for in-memory tables
        Ok(())
    }

    async fn get_table_stats(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Option<TableStats>> {
        // Check if we have stored stats in metadata
        if let Some(metadata) = self.get_stored_table_metadata(schema, table) {
            return Ok(metadata.stats);
        }
        Ok(None)
    }

    async fn analyze_table(
        &self,
        schema: &str,
        table: &str,
        _columns: Option<Vec<String>>,
    ) -> Result<()> {
        // For in-memory tables, we could compute stats from the actual data
        // For now, this is a no-op
        if let Some(schema_provider) = self.schema(schema) {
            if let Ok(Some(_table_provider)) = schema_provider.table(table).await {
                // TODO: Compute statistics from table data
                // and store in table_metadata
            }
        }
        Ok(())
    }
    
    async fn get_table_provider(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        if let Some(schema_provider) = self.schema(schema) {
            Ok(schema_provider.table(table).await?)
        } else {
            Ok(None)
        }
    }
}