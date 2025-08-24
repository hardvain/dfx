use serde::{Deserialize, Serialize};
use std::fmt;

/// Comprehensive enum of all supported catalog types
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CatalogType {
    // ===== Apache/Open Source =====
    /// Apache Hive Metastore - Most widely adopted metadata store
    HiveMetastore,
    /// Apache Iceberg REST Catalog
    IcebergRest,
    /// Apache Iceberg with Nessie (Git-like versioning)
    IcebergNessie,
    /// Apache Iceberg with AWS Glue
    IcebergGlue,
    /// Apache Iceberg with Hive Metastore
    IcebergHive,
    /// Apache Iceberg with JDBC backend
    IcebergJdbc,

    // ===== AWS =====
    /// AWS Glue Data Catalog
    AwsGlue,
    /// AWS Lake Formation (built on Glue)
    AwsLakeFormation,

    // ===== Azure =====
    /// Azure Data Catalog (legacy)
    AzureDataCatalog,
    /// Azure Synapse Metastore
    AzureSynapse,

    // ===== Google Cloud =====
    /// Google Cloud Data Catalog
    GcpDataCatalog,
    /// BigQuery Metastore
    BigQuery,

    // ===== Multi-Cloud =====
    /// Databricks Unity Catalog
    UnityDatabricks,
    /// Snowflake Information Schema
    Snowflake,

    // ===== Table Format Catalogs =====
    /// Delta Lake Catalog
    DeltaLake,
    /// Apache Hudi Catalog
    Hudi,
    /// Apache Paimon (incubating)
    Paimon,

    // ===== Streaming/Schema Registries =====
    /// Confluent Schema Registry
    ConfluentSchemaRegistry,
    /// AWS Glue Schema Registry
    AwsGlueSchemaRegistry,

    // ===== Database-Specific =====
    /// PostgreSQL Information Schema
    PostgreSql,
    /// MySQL Information Schema
    MySql,
    /// Oracle Data Dictionary
    Oracle,
    /// SQL Server System Catalogs
    SqlServer,
    /// MongoDB Atlas Data Lake
    MongoDbAtlas,
    /// Elasticsearch Catalog API
    Elasticsearch,
    /// ClickHouse System Tables
    ClickHouse,
    /// Apache Druid Metadata Store
    Druid,
    /// Apache Pinot Metadata
    Pinot,
    /// DuckDB Information Schema
    DuckDb,

    // ===== Data Mesh/Modern Platforms =====
    /// Starburst Galaxy (Trino-based)
    StarburstGalaxy,
    /// Dremio Arctic (Iceberg catalog with Git-like semantics)
    DremioArctic,
    /// Tabular (Iceberg-focused REST catalog)
    Tabular,

    // ===== File-Based/Simple =====
    /// File system directory structure
    FileSystem,
    /// S3 Inventory
    S3Inventory,
    /// Git-based catalog (YAML/JSON in Git)
    GitBased,

    // ===== Custom/Internal =====
    /// Custom in-memory catalog for testing
    InMemory,
    /// Custom catalog implementation
    Custom(String),
}

impl CatalogType {
    /// Returns the display name for the catalog type
    pub fn display_name(&self) -> &str {
        match self {
            Self::HiveMetastore => "Apache Hive Metastore",
            Self::IcebergRest => "Apache Iceberg REST Catalog",
            Self::IcebergNessie => "Apache Iceberg with Nessie",
            Self::IcebergGlue => "Apache Iceberg with AWS Glue",
            Self::IcebergHive => "Apache Iceberg with Hive Metastore",
            Self::IcebergJdbc => "Apache Iceberg with JDBC",
            Self::AwsGlue => "AWS Glue Data Catalog",
            Self::AwsLakeFormation => "AWS Lake Formation",
            Self::AzureDataCatalog => "Azure Data Catalog",
            Self::AzureSynapse => "Azure Synapse Metastore",
            Self::GcpDataCatalog => "Google Cloud Data Catalog",
            Self::BigQuery => "BigQuery Metastore",
            Self::UnityDatabricks => "Databricks Unity Catalog",
            Self::Snowflake => "Snowflake Information Schema",
            Self::DeltaLake => "Delta Lake Catalog",
            Self::Hudi => "Apache Hudi Catalog",
            Self::Paimon => "Apache Paimon",
            Self::ConfluentSchemaRegistry => "Confluent Schema Registry",
            Self::AwsGlueSchemaRegistry => "AWS Glue Schema Registry",
            Self::PostgreSql => "PostgreSQL Information Schema",
            Self::MySql => "MySQL Information Schema",
            Self::Oracle => "Oracle Data Dictionary",
            Self::SqlServer => "SQL Server System Catalogs",
            Self::MongoDbAtlas => "MongoDB Atlas Data Lake",
            Self::Elasticsearch => "Elasticsearch Catalog",
            Self::ClickHouse => "ClickHouse System Tables",
            Self::Druid => "Apache Druid Metadata",
            Self::Pinot => "Apache Pinot Metadata",
            Self::DuckDb => "DuckDB Information Schema",
            Self::StarburstGalaxy => "Starburst Galaxy",
            Self::DremioArctic => "Dremio Arctic",
            Self::Tabular => "Tabular",
            Self::FileSystem => "File System",
            Self::S3Inventory => "S3 Inventory",
            Self::GitBased => "Git-based Catalog",
            Self::InMemory => "In-Memory Catalog",
            Self::Custom(name) => name,
        }
    }

    /// Returns whether this catalog type is currently implemented
    pub fn is_implemented(&self) -> bool {
        matches!(
            self,
            Self::InMemory | Self::FileSystem | Self::PostgreSql | Self::MySql
        )
    }
}

impl fmt::Display for CatalogType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.display_name())
    }
}
