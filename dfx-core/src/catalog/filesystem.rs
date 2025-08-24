//! FileSystem catalog implementation
//! 
//! This module provides filesystem-based catalog functionality including:
//! - Extension trait for SessionContext
//! - CatalogProvider implementation
//! - Table discovery from filesystem

use crate::catalog::provider::{
    CatalogConfig, CatalogProvider as DfxCatalogProvider, DatabaseInfo, FileFormat, TableMetadata,
    TableStats, TableType,
};
use crate::catalog::types::CatalogType;
use anyhow::{anyhow, Result};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use parking_lot::RwLock;
use std::any::Any;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

// ============================================================================
// Extension Trait
// ============================================================================

/// Extension trait for filesystem catalog operations on SessionContext
#[async_trait]
pub trait FileSystemCatalogExt {
    /// Register all Parquet files in a directory as a single table
    async fn register_parquet_directory(&self, name: &str, path: &str) -> Result<()>;
    
    /// Register all CSV files in a directory as a single table
    async fn register_csv_directory(&self, name: &str, path: &str) -> Result<()>;
    
    /// Register all JSON files in a directory as a single table
    async fn register_json_directory(&self, name: &str, path: &str) -> Result<()>;
    
    /// Auto-discover and register all tables in a directory
    /// Each subdirectory becomes a table
    async fn register_directory_as_schema(&self, schema_name: &str, path: &str) -> Result<()>;
    
    /// Register a single file as a table (auto-detect format)
    async fn register_file(&self, name: &str, path: &str) -> Result<()>;
}

// ============================================================================
// Extension Implementation
// ============================================================================

#[async_trait]
impl FileSystemCatalogExt for SessionContext {
    async fn register_parquet_directory(&self, name: &str, path: &str) -> Result<()> {
        use datafusion::datasource::file_format::parquet::ParquetFormat;
        use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
        
        let dir_path = Path::new(path);
        if !dir_path.is_dir() {
            return Err(anyhow!("Path {} is not a directory", path));
        }

        // Check for parquet files
        let has_parquet = std::fs::read_dir(dir_path)?
            .any(|entry| {
                entry
                    .ok()
                    .and_then(|e| e.path().extension().map(|ext| ext == "parquet"))
                    .unwrap_or(false)
            });

        if !has_parquet {
            return Err(anyhow!("No parquet files found in directory {}", path));
        }

        let table_path = ListingTableUrl::parse(path)?;
        let listing_options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension(".parquet");
        
        let config = ListingTableConfig::new(table_path)
            .with_listing_options(listing_options);
        
        let table = ListingTable::try_new(config)?;
        self.register_table(name, Arc::new(table))?;
        
        Ok(())
    }
    
    async fn register_csv_directory(&self, name: &str, path: &str) -> Result<()> {
        use datafusion::datasource::file_format::csv::CsvFormat;
        use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
        
        let dir_path = Path::new(path);
        if !dir_path.is_dir() {
            return Err(anyhow!("Path {} is not a directory", path));
        }
        
        let table_path = ListingTableUrl::parse(path)?;
        let listing_options = ListingOptions::new(Arc::new(CsvFormat::default()))
            .with_file_extension(".csv");
        
        let config = ListingTableConfig::new(table_path)
            .with_listing_options(listing_options);
        
        let table = ListingTable::try_new(config)?;
        self.register_table(name, Arc::new(table))?;
        
        Ok(())
    }
    
    async fn register_json_directory(&self, name: &str, path: &str) -> Result<()> {
        use datafusion::datasource::file_format::json::JsonFormat;
        use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
        
        let dir_path = Path::new(path);
        if !dir_path.is_dir() {
            return Err(anyhow!("Path {} is not a directory", path));
        }
        
        let table_path = ListingTableUrl::parse(path)?;
        let listing_options = ListingOptions::new(Arc::new(JsonFormat::default()))
            .with_file_extension(".json");
        
        let config = ListingTableConfig::new(table_path)
            .with_listing_options(listing_options);
        
        let table = ListingTable::try_new(config)?;
        self.register_table(name, Arc::new(table))?;
        
        Ok(())
    }
    
    async fn register_directory_as_schema(&self, schema_name: &str, path: &str) -> Result<()> {
        let dir_path = Path::new(path);
        if !dir_path.is_dir() {
            return Err(anyhow!("Path {} is not a directory", path));
        }
        
        // Each subdirectory becomes a table
        for entry in std::fs::read_dir(dir_path)? {
            let entry = entry?;
            let path = entry.path();
            
            if path.is_dir() {
                if let Some(table_name) = path.file_name().and_then(|n| n.to_str()) {
                    // Skip hidden directories
                    if table_name.starts_with('.') {
                        continue;
                    }
                    
                    let full_table_name = format!("{}.{}", schema_name, table_name);
                    let path_str = path.to_string_lossy();
                    
                    // Try different formats
                    if self.register_parquet_directory(&full_table_name, &path_str).await.is_ok() {
                        println!("Registered parquet table: {}", full_table_name);
                    } else if self.register_csv_directory(&full_table_name, &path_str).await.is_ok() {
                        println!("Registered CSV table: {}", full_table_name);
                    } else if self.register_json_directory(&full_table_name, &path_str).await.is_ok() {
                        println!("Registered JSON table: {}", full_table_name);
                    }
                }
            }
        }
        
        Ok(())
    }
    
    async fn register_file(&self, name: &str, path: &str) -> Result<()> {
        let file_path = Path::new(path);
        
        if !file_path.exists() {
            return Err(anyhow!("File {} does not exist", path));
        }
        
        // Detect format by extension
        match file_path.extension().and_then(|s| s.to_str()) {
            Some("parquet") => {
                use datafusion::execution::options::ParquetReadOptions;
                self.register_parquet(name, path, ParquetReadOptions::default()).await?
            }
            Some("csv") => {
                use datafusion::execution::options::CsvReadOptions;
                self.register_csv(name, path, CsvReadOptions::default()).await?
            }
            Some("json") => {
                use datafusion::execution::options::NdJsonReadOptions;
                self.register_json(name, path, NdJsonReadOptions::default()).await?
            }
            _ => return Err(anyhow!("Unsupported file format for {}", path)),
        }
        
        Ok(())
    }
}

// ============================================================================
// Catalog Provider Implementation
// ============================================================================

/// File system based catalog that discovers tables from directory structure
#[derive(Debug)]
pub struct FileSystemCatalog {
    config: CatalogConfig,
    base_path: PathBuf,
    schemas: Arc<RwLock<HashMap<String, Arc<dyn SchemaProvider>>>>,
}

impl FileSystemCatalog {
    pub fn new(config: CatalogConfig) -> Result<Self> {
        let base_path = config
            .properties
            .get("base_path")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        
        Ok(Self {
            config,
            base_path,
            schemas: Arc::new(RwLock::new(HashMap::new())),
        })
    }
    
    /// Scan directory for schema directories
    async fn discover_schemas(&self) -> Result<Vec<String>> {
        let mut schemas = Vec::new();
        
        if self.base_path.exists() && self.base_path.is_dir() {
            for entry in std::fs::read_dir(&self.base_path)? {
                let entry = entry?;
                let path = entry.path();
                
                if path.is_dir() {
                    if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                        // Skip hidden directories
                        if !name.starts_with('.') {
                            schemas.push(name.to_string());
                        }
                    }
                }
            }
        }
        
        Ok(schemas)
    }
    
    /// Discover tables in a schema directory
    async fn discover_tables(&self, schema: &str) -> Result<Vec<TableInfo>> {
        let schema_path = self.base_path.join(schema);
        let mut tables = Vec::new();
        
        if !schema_path.exists() || !schema_path.is_dir() {
            return Ok(tables);
        }
        
        for entry in std::fs::read_dir(&schema_path)? {
            let entry = entry?;
            let path = entry.path();
            
            // Check for directories (multi-file tables)
            if path.is_dir() {
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    if !name.starts_with('.') {
                        // Detect format from files in directory
                        if let Some(format) = detect_directory_format(&path) {
                            tables.push(TableInfo {
                                name: name.to_string(),
                                path: path.to_string_lossy().to_string(),
                                format,
                                is_directory: true,
                            });
                        }
                    }
                }
            }
            // Check for single files
            else if let Some(name) = path.file_stem().and_then(|n| n.to_str()) {
                if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
                    let format = match ext {
                        "parquet" => FileFormat::Parquet,
                        "csv" => FileFormat::Csv,
                        "json" => FileFormat::Json,
                        _ => continue,
                    };
                    
                    tables.push(TableInfo {
                        name: name.to_string(),
                        path: path.to_string_lossy().to_string(),
                        format,
                        is_directory: false,
                    });
                }
            }
        }
        
        Ok(tables)
    }
}

// ============================================================================
// DataFusion CatalogProvider Implementation
// ============================================================================

impl CatalogProvider for FileSystemCatalog {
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
        let schema_path = self.base_path.join(name);
        if !schema_path.exists() {
            std::fs::create_dir_all(&schema_path)
                .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
        }
        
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
// DFX CatalogProvider Implementation
// ============================================================================

#[async_trait]
impl DfxCatalogProvider for FileSystemCatalog {
    fn catalog_type(&self) -> CatalogType {
        CatalogType::FileSystem
    }

    async fn list_databases(&self) -> Result<Vec<DatabaseInfo>> {
        let schemas = self.discover_schemas().await?;
        
        Ok(schemas
            .into_iter()
            .map(|name| {
                let path = self.base_path.join(&name);
                DatabaseInfo {
                    name,
                    owner: None,
                    location: Some(path.to_string_lossy().to_string()),
                    properties: HashMap::new(),
                }
            })
            .collect())
    }

    async fn get_database(&self, name: &str) -> Result<Option<DatabaseInfo>> {
        let path = self.base_path.join(name);
        
        if path.exists() && path.is_dir() {
            Ok(Some(DatabaseInfo {
                name: name.to_string(),
                owner: None,
                location: Some(path.to_string_lossy().to_string()),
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
        let schema_path = self.base_path.join(name);
        std::fs::create_dir_all(&schema_path)?;
        
        use datafusion::catalog::MemorySchemaProvider;
        let schema = Arc::new(MemorySchemaProvider::new());
        self.register_schema(name, schema)?;
        
        Ok(())
    }

    async fn drop_database(&self, name: &str, cascade: bool) -> Result<()> {
        let schema_path = self.base_path.join(name);
        
        if cascade && schema_path.exists() {
            std::fs::remove_dir_all(&schema_path)?;
        }
        
        self.deregister_schema(name, cascade)?;
        Ok(())
    }

    async fn list_tables_with_metadata(&self, schema: &str) -> Result<Vec<TableMetadata>> {
        let table_infos = self.discover_tables(schema).await?;
        
        Ok(table_infos
            .into_iter()
            .map(|info| TableMetadata {
                name: info.name,
                schema: Arc::new(arrow::datatypes::Schema::empty()), // TODO: Read actual schema
                location: Some(info.path),
                table_type: TableType::External,
                properties: HashMap::new(),
                stats: None,
            })
            .collect())
    }

    async fn get_table_metadata(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Option<TableMetadata>> {
        let tables = self.discover_tables(schema).await?;
        
        if let Some(info) = tables.into_iter().find(|t| t.name == table) {
            Ok(Some(TableMetadata {
                name: info.name,
                schema: Arc::new(arrow::datatypes::Schema::empty()), // TODO: Read actual schema
                location: Some(info.path),
                table_type: TableType::External,
                properties: HashMap::new(),
                stats: None,
            }))
        } else {
            Ok(None)
        }
    }

    async fn create_table(
        &self,
        schema: &str,
        _table: &str,
        _table_schema: SchemaRef,
        location: Option<String>,
        _properties: HashMap<String, String>,
    ) -> Result<()> {
        if location.is_none() {
            // For managed tables, ensure the schema directory exists
            let schema_path = self.base_path.join(schema);
            std::fs::create_dir_all(&schema_path)?;
        }
        
        // TODO: Actually create the table file/directory
        Ok(())
    }

    async fn drop_table(&self, schema: &str, table: &str, if_exists: bool) -> Result<()> {
        // Try both file and directory
        let schema_path = self.base_path.join(schema);
        
        // Try common file extensions
        for ext in &["parquet", "csv", "json"] {
            let file_path = schema_path.join(format!("{}.{}", table, ext));
            if file_path.exists() {
                std::fs::remove_file(&file_path)?;
                return Ok(());
            }
        }
        
        // Try directory
        let dir_path = schema_path.join(table);
        if dir_path.exists() && dir_path.is_dir() {
            std::fs::remove_dir_all(&dir_path)?;
            return Ok(());
        }
        
        if !if_exists {
            return Err(anyhow!("Table {}.{} does not exist", schema, table));
        }
        
        Ok(())
    }

    async fn rename_table(
        &self,
        schema: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<()> {
        let schema_path = self.base_path.join(schema);
        
        // Try file rename
        for ext in &["parquet", "csv", "json"] {
            let old_path = schema_path.join(format!("{}.{}", old_name, ext));
            if old_path.exists() {
                let new_path = schema_path.join(format!("{}.{}", new_name, ext));
                std::fs::rename(&old_path, &new_path)?;
                return Ok(());
            }
        }
        
        // Try directory rename
        let old_dir = schema_path.join(old_name);
        if old_dir.exists() && old_dir.is_dir() {
            let new_dir = schema_path.join(new_name);
            std::fs::rename(&old_dir, &new_dir)?;
            return Ok(());
        }
        
        Err(anyhow!("Table {}.{} not found", schema, old_name))
    }

    async fn refresh_table(&self, _schema: &str, _table: &str) -> Result<()> {
        // Re-scan the file to update metadata
        // For filesystem catalog, this is mostly a no-op
        Ok(())
    }

    async fn get_table_stats(
        &self,
        _schema: &str,
        _table: &str,
    ) -> Result<Option<TableStats>> {
        // TODO: Read statistics from file metadata (e.g., parquet metadata)
        Ok(None)
    }

    async fn analyze_table(
        &self,
        _schema: &str,
        _table: &str,
        _columns: Option<Vec<String>>,
    ) -> Result<()> {
        // TODO: Compute and cache statistics
        Ok(())
    }
    
    async fn get_table_provider(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        use datafusion::datasource::file_format::{csv::CsvFormat, json::JsonFormat, parquet::ParquetFormat};
        use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
        
        let tables = self.discover_tables(schema).await?;
        
        if let Some(info) = tables.into_iter().find(|t| t.name == table) {
            let table_path = ListingTableUrl::parse(&info.path)?;
            
            let listing_options = match info.format {
                FileFormat::Parquet => {
                    ListingOptions::new(Arc::new(ParquetFormat::default()))
                        .with_file_extension(".parquet")
                }
                FileFormat::Csv => {
                    ListingOptions::new(Arc::new(CsvFormat::default()))
                        .with_file_extension(".csv")
                }
                FileFormat::Json => {
                    ListingOptions::new(Arc::new(JsonFormat::default()))
                        .with_file_extension(".json")
                }
                _ => return Ok(None),
            };
            
            let config = ListingTableConfig::new(table_path)
                .with_listing_options(listing_options);
            
            let table = ListingTable::try_new(config)?;
            Ok(Some(Arc::new(table)))
        } else {
            Ok(None)
        }
    }
    
    fn default_file_format(&self) -> Option<FileFormat> {
        Some(FileFormat::Parquet)
    }
}

// ============================================================================
// Helper Types and Functions
// ============================================================================

#[derive(Debug, Clone)]
struct TableInfo {
    name: String,
    path: String,
    format: FileFormat,
    is_directory: bool,
}

/// Detect the format of files in a directory
fn detect_directory_format(path: &Path) -> Option<FileFormat> {
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let path = entry.path();
            if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
                return match ext {
                    "parquet" => Some(FileFormat::Parquet),
                    "csv" => Some(FileFormat::Csv),
                    "json" => Some(FileFormat::Json),
                    _ => continue,
                };
            }
        }
    }
    None
}