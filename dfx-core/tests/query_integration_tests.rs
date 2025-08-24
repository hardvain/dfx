//! Comprehensive integration tests for DfxEngine, DfxFrame, and UDF functionality

use anyhow::Result;
use arrow::array::{Array, Float64Array, Int64Array, ArrayRef};
use arrow::datatypes::DataType;
use datafusion::logical_expr::{col, lit, Volatility};
use datafusion::functions_aggregate::expr_fn::{avg, count, max, min};
use datafusion::prelude::*;
use dfx_core::{
    DfxEngine, ExecutionMode, Accumulator,
};
use std::sync::Arc;
use datafusion::scalar::ScalarValue;

const NYC_PARQUET_PATH: &str = "../resources/nyc.parquet";

/// Helper to create a test engine
async fn create_test_engine() -> Result<DfxEngine> {
    let engine = DfxEngine::new()?;
    // Register the NYC parquet file as a table for SQL tests
    engine.register_parquet("nyc", NYC_PARQUET_PATH).await?;
    Ok(engine)
}

#[tokio::test]
async fn test_read_parquet_and_basic_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Test reading parquet file
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?;
    
    // Test schema access
    let schema = df.schema();
    assert!(schema.fields().len() > 0, "Schema should have fields");
    
    // Test count
    let count = df.clone().count().await?;
    assert!(count > 0, "Should have rows in NYC dataset");
    
    // Test limit
    let limited = df.clone().limit(0, Some(10))?;
    let limited_count = limited.count().await?;
    assert_eq!(limited_count, 10, "Limit should return exactly 10 rows");
    
    Ok(())
}

#[tokio::test]
async fn test_sql_queries() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Test basic SELECT
    let df = engine.sql("SELECT * FROM nyc LIMIT 5").await?;
    let results = df.collect().await?;
    assert_eq!(results[0].num_rows(), 5, "Should return 5 rows");
    
    // Test aggregation query
    let df = engine.sql("SELECT COUNT(*) as total FROM nyc").await?;
    let results = df.collect().await?;
    assert_eq!(results.len(), 1, "Aggregation should return one batch");
    assert_eq!(results[0].num_rows(), 1, "Count should return one row");
    
    // Test GROUP BY
    let df = engine.sql("
        SELECT passenger_count, COUNT(*) as trips 
        FROM nyc 
        WHERE passenger_count IS NOT NULL
        GROUP BY passenger_count 
        ORDER BY passenger_count
        LIMIT 10
    ").await?;
    let results = df.collect().await?;
    assert!(results[0].num_rows() > 0, "GROUP BY should return results");
    
    Ok(())
}

#[tokio::test]
async fn test_filter_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?;
    
    // Test simple filter
    let filtered = df.clone()
        .filter(col("passenger_count").eq(lit(1)))?;
    let count_1 = filtered.count().await?;
    
    // Test complex filter
    let complex_filtered = df.clone()
        .filter(
            col("passenger_count").gt(lit(1))
                .and(col("passenger_count").lt(lit(5)))
        )?;
    let count_complex = complex_filtered.count().await?;
    
    assert!(count_1 > 0, "Should have trips with 1 passenger");
    assert!(count_complex > 0, "Should have trips with 2-4 passengers");
    assert!(count_complex < count_1, "Complex filter should return fewer rows");
    
    Ok(())
}

#[tokio::test]
async fn test_select_and_projection() -> Result<()> {
    let engine = create_test_engine().await?;
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?;
    
    // Test column selection
    let selected = df.clone()
        .select(vec![col("passenger_count"), col("fare_amount")])?
        .limit(0, Some(5))?;
    
    let results = selected.collect().await?;
    assert_eq!(results[0].num_columns(), 2, "Should have 2 columns");
    
    // Test select with expressions
    let with_calc = df.clone()
        .select(vec![
            col("passenger_count"),
            col("fare_amount"),
            (col("fare_amount") * lit(1.1)).alias("fare_with_tax"),
        ])?
        .limit(0, Some(5))?;
    
    let results = with_calc.collect().await?;
    assert_eq!(results[0].num_columns(), 3, "Should have 3 columns including calculated");
    
    Ok(())
}

#[tokio::test]
async fn test_aggregation_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?;
    
    // Test basic aggregation
    let aggregated = df.clone()
        .aggregate(
            vec![],
            vec![
                count(col("passenger_count")).alias("total_trips"),
                avg(col("fare_amount")).alias("avg_fare"),
                max(col("fare_amount")).alias("max_fare"),
                min(col("fare_amount")).alias("min_fare"),
            ],
        )?;
    
    let results = aggregated.collect().await?;
    assert_eq!(results[0].num_rows(), 1, "Global aggregation should return 1 row");
    assert_eq!(results[0].num_columns(), 4, "Should have 4 aggregate columns");
    
    // Test grouped aggregation
    let grouped = df.clone()
        .filter(col("passenger_count").is_not_null())?
        .aggregate(
            vec![col("passenger_count")],
            vec![
                count(lit(1)).alias("trip_count"),
                avg(col("fare_amount")).alias("avg_fare"),
            ],
        )?
        .sort(vec![col("passenger_count").sort(true, true)])?
        .limit(0, Some(5))?;
    
    let results = grouped.collect().await?;
    assert!(results[0].num_rows() > 0, "Grouped aggregation should return rows");
    assert_eq!(results[0].num_columns(), 3, "Should have group key + 2 aggregates");
    
    Ok(())
}

#[tokio::test]
async fn test_sort_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?;
    
    // Test simple sort
    let sorted = df.clone()
        .select(vec![col("passenger_count"), col("fare_amount")])?
        .filter(col("passenger_count").is_not_null())?
        .sort(vec![col("fare_amount").sort(false, true)])? // DESC
        .limit(0, Some(10))?;
    
    let results = sorted.collect().await?;
    let fare_array = results[0]
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    
    // Verify descending order
    for i in 1..fare_array.len() {
        if !fare_array.is_null(i) && !fare_array.is_null(i-1) {
            assert!(
                fare_array.value(i-1) >= fare_array.value(i),
                "Results should be in descending order"
            );
        }
    }
    
    Ok(())
}

#[tokio::test]
async fn test_scalar_udf() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Create a scalar UDF that doubles the input
    let _double_udf = engine.create_scalar_udf(
        "double_fare",
        vec![DataType::Float64],
        DataType::Float64,
        |args| {
            let input = args[0].as_any().downcast_ref::<Float64Array>().unwrap();
            let output: Float64Array = input.iter()
                .map(|v| v.map(|x| x * 2.0))
                .collect();
            Ok(Arc::new(output) as ArrayRef)
        },
    );
    
    // Test UDF in SQL
    let df = engine.sql("
        SELECT fare_amount, double_fare(fare_amount) as doubled 
        FROM nyc 
        WHERE fare_amount IS NOT NULL
        LIMIT 5
    ").await?;
    
    let results = df.collect().await?;
    let fare_array = results[0].column(0).as_any().downcast_ref::<Float64Array>().unwrap();
    let doubled_array = results[0].column(1).as_any().downcast_ref::<Float64Array>().unwrap();
    
    for i in 0..fare_array.len() {
        if !fare_array.is_null(i) {
            let expected = fare_array.value(i) * 2.0;
            let actual = doubled_array.value(i);
            assert!((expected - actual).abs() < 0.001, "UDF should double the value");
        }
    }
    
    // Test deregistration
    engine.deregister_udf("double_fare")?;
    
    Ok(())
}

#[tokio::test]
async fn test_scalar_udf_with_volatility() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Create a volatile UDF (e.g., adds random noise)
    let noisy_udf = engine.create_scalar_udf_with_volatility(
        "add_noise",
        vec![DataType::Float64],
        DataType::Float64,
        Volatility::Volatile,
        |args| {
            let input = args[0].as_any().downcast_ref::<Float64Array>().unwrap();
            let output: Float64Array = input.iter()
                .map(|v| v.map(|x| x + 0.01)) // Add small constant instead of random for testing
                .collect();
            Ok(Arc::new(output) as ArrayRef)
        },
    );
    
    // Test the volatile UDF
    let _noisy_udf = noisy_udf;
    let df = engine.sql("
        SELECT fare_amount, add_noise(fare_amount) as noisy 
        FROM nyc 
        WHERE fare_amount IS NOT NULL
        LIMIT 5
    ").await?;
    
    let results = df.collect().await?;
    assert_eq!(results[0].num_columns(), 2, "Should have original and noisy columns");
    
    Ok(())
}

// Custom accumulator for testing aggregate UDFs
#[derive(Debug)]
struct CustomSumAccumulator {
    sum: Option<f64>,
}

impl CustomSumAccumulator {
    fn new() -> Self {
        Self { sum: None }
    }
}

impl Accumulator for CustomSumAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        
        let array = values[0].as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..array.len() {
            if !array.is_null(i) {
                let value = array.value(i);
                self.sum = Some(self.sum.unwrap_or(0.0) + value);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> datafusion::error::Result<ScalarValue> {
        Ok(ScalarValue::Float64(self.sum))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn state(&mut self) -> datafusion::error::Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Float64(self.sum)])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::error::Result<()> {
        if states.is_empty() {
            return Ok(());
        }
        
        let array = states[0].as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..array.len() {
            if !array.is_null(i) {
                let value = array.value(i);
                self.sum = Some(self.sum.unwrap_or(0.0) + value);
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn test_aggregate_udf() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Create a custom sum aggregate UDF
    let _custom_sum = engine.create_aggregate_udf(
        "custom_sum",
        vec![DataType::Float64],
        DataType::Float64,
        || Box::new(CustomSumAccumulator::new()),
    );
    
    // Test the aggregate UDF
    let df = engine.sql("
        SELECT custom_sum(fare_amount) as total_fare 
        FROM nyc 
        WHERE fare_amount IS NOT NULL AND fare_amount > 0
        LIMIT 1000
    ").await?;
    
    let results = df.collect().await?;
    assert_eq!(results[0].num_rows(), 1, "Aggregate should return one row");
    
    // Verify against built-in sum
    let verification_df = engine.sql("
        SELECT SUM(fare_amount) as total_fare 
        FROM nyc 
        WHERE fare_amount IS NOT NULL AND fare_amount > 0
        LIMIT 1000
    ").await?;
    
    let verification_results = verification_df.collect().await?;
    
    let custom_sum_value = results[0].column(0).as_any()
        .downcast_ref::<Float64Array>().unwrap().value(0);
    let builtin_sum_value = verification_results[0].column(0).as_any()
        .downcast_ref::<Float64Array>().unwrap().value(0);
    
    assert!((custom_sum_value - builtin_sum_value).abs() < 0.01, 
            "Custom sum should match built-in sum");
    
    Ok(())
}

#[tokio::test]
async fn test_distinct_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?;
    
    // Test distinct
    let distinct = df.clone()
        .select(vec![col("passenger_count")])?
        .filter(col("passenger_count").is_not_null())?
        .distinct()?
        .sort(vec![col("passenger_count").sort(true, true)])?;
    
    let results = distinct.collect().await?;
    
    // Check that we have unique passenger counts
    let passenger_counts = results[0].column(0).as_any()
        .downcast_ref::<Int64Array>().unwrap();
    
    let mut seen = std::collections::HashSet::new();
    for i in 0..passenger_counts.len() {
        if !passenger_counts.is_null(i) {
            let value = passenger_counts.value(i);
            assert!(seen.insert(value), "Distinct should return unique values");
        }
    }
    
    Ok(())
}

#[tokio::test]
async fn test_union_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?;
    
    // Create two dataframes to union
    let df1 = df.clone()
        .filter(col("passenger_count").eq(lit(1)))?
        .limit(0, Some(5))?;
    
    let df2 = df.clone()
        .filter(col("passenger_count").eq(lit(2)))?
        .limit(0, Some(5))?;
    
    // Test union
    let unioned = df1.union(df2)?;
    let count = unioned.count().await?;
    assert_eq!(count, 10, "Union should combine both dataframes");
    
    // Test union distinct
    let df3 = df.clone()
        .filter(col("passenger_count").eq(lit(1)))?
        .limit(0, Some(5))?;
    
    let df4 = df.clone()
        .filter(col("passenger_count").eq(lit(2)))?
        .limit(0, Some(3))?;
    
    // Union distinct of different dataframes
    let union_distinct = df3.union_distinct(df4)?;
    let distinct_count = union_distinct.count().await?;
    
    // Should have at most 8 rows (5 + 3) and at least 3 (if all were duplicates, which they aren't)
    assert!(distinct_count <= 8, "Union distinct should not exceed sum of inputs");
    assert!(distinct_count >= 3, "Union distinct should have at least the smaller set");
    
    Ok(())
}

#[tokio::test]
async fn test_join_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Create two simple dataframes for joining
    // Use subqueries to avoid table qualification issues
    let df1 = engine.sql("
        SELECT passenger_count as pc1, COUNT(*) as trip_count
        FROM nyc
        WHERE passenger_count IS NOT NULL
        GROUP BY passenger_count
    ").await?;
    
    let df2 = engine.sql("
        SELECT passenger_count as pc2, AVG(fare_amount) as avg_fare
        FROM nyc
        WHERE passenger_count IS NOT NULL
        GROUP BY passenger_count
    ").await?;
    
    // Test inner join with different column names to avoid duplicates
    let joined = df1.join(
        df2,
        JoinType::Inner,
        &["pc1"],
        &["pc2"],
    )?;
    
    let results = joined.collect().await?;
    assert!(results[0].num_rows() > 0, "Join should produce results");
    // After join, we have: pc1, trip_count, pc2, avg_fare
    assert_eq!(results[0].num_columns(), 4, "Should have 4 columns after join");
    
    Ok(())
}

#[tokio::test]
async fn test_window_functions() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Test window functions via SQL (DataFusion built-in window functions)
    let df = engine.sql("
        SELECT 
            passenger_count,
            fare_amount,
            ROW_NUMBER() OVER (PARTITION BY passenger_count ORDER BY fare_amount DESC) as row_num,
            RANK() OVER (PARTITION BY passenger_count ORDER BY fare_amount DESC) as rank
        FROM nyc
        WHERE passenger_count IS NOT NULL AND fare_amount IS NOT NULL
        LIMIT 100
    ").await?;
    
    let results = df.collect().await?;
    assert_eq!(results[0].num_columns(), 4, "Should have 4 columns including window functions");
    
    Ok(())
}

#[tokio::test]
async fn test_write_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?;
    
    // Test writing to parquet
    let output_path = "/tmp/test_output.parquet";
    let small_df = df.clone().limit(0, Some(100))?;
    small_df.write_parquet(output_path).await?;
    
    // Read back and verify
    let read_back = engine.read_parquet(output_path).await?;
    let count = read_back.count().await?;
    assert_eq!(count, 100, "Should write and read back 100 rows");
    
    // Clean up
    std::fs::remove_file(output_path).ok();
    
    // Test writing to CSV
    let csv_path = "/tmp/test_output.csv";
    let small_df = df.clone().limit(0, Some(50))?;
    small_df.write_csv(csv_path).await?;
    
    // Read back and verify
    engine.register_csv("test_csv", csv_path).await?;
    let csv_df = engine.sql("SELECT COUNT(*) FROM test_csv").await?;
    let _results = csv_df.collect().await?;
    
    // Clean up
    std::fs::remove_file(csv_path).ok();
    
    Ok(())
}

#[tokio::test]
async fn test_execution_modes() -> Result<()> {
    // Test different execution modes
    let query_engine = DfxEngine::with_mode(ExecutionMode::Query)?;
    assert_eq!(query_engine.mode(), ExecutionMode::Query);
    
    let etl_engine = DfxEngine::with_mode(ExecutionMode::ETL)?;
    assert_eq!(etl_engine.mode(), ExecutionMode::ETL);
    
    let streaming_engine = DfxEngine::with_mode(ExecutionMode::Streaming)?;
    assert_eq!(streaming_engine.mode(), ExecutionMode::Streaming);
    
    Ok(())
}

#[tokio::test]
async fn test_catalog_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // List catalogs
    let catalogs = engine.list_catalogs();
    assert!(!catalogs.is_empty(), "Should have at least one catalog");
    
    // List schemas
    let schemas = engine.list_schemas(&catalogs[0])?;
    assert!(!schemas.is_empty(), "Should have at least one schema");
    
    // List tables
    let tables = engine.list_tables()?;
    assert!(tables.iter().any(|t| t.contains("nyc")), "Should contain nyc table");
    
    Ok(())
}

#[tokio::test]
async fn test_explain_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?;
    
    // Test explain
    let explained = df.clone()
        .filter(col("passenger_count").eq(lit(1)))?
        .select(vec![col("fare_amount")])?
        .explain(false, false).await?;
    
    let results = explained.collect().await?;
    assert!(results[0].num_rows() > 0, "Explain should return plan");
    
    Ok(())
}

#[tokio::test]
async fn test_complex_query_pipeline() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Complex multi-stage query pipeline
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?
        .filter(col("passenger_count").is_not_null())?
        .filter(col("fare_amount").gt(lit(0.0)))?
        .select(vec![
            col("passenger_count"),
            col("fare_amount"),
            col("tip_amount"),
            (col("fare_amount") + col("tip_amount")).alias("total_amount"),
        ])?
        .aggregate(
            vec![col("passenger_count")],
            vec![
                count(lit(1)).alias("trip_count"),
                avg(col("fare_amount")).alias("avg_fare"),
                avg(col("tip_amount")).alias("avg_tip"),
                avg(col("total_amount")).alias("avg_total"),
            ],
        )?
        .filter(col("trip_count").gt(lit(10)))?
        .sort(vec![col("avg_total").sort(false, true)])?
        .limit(0, Some(10))?;
    
    let results = df.collect().await?;
    // There might be fewer than 10 groups that meet the criteria
    assert!(results[0].num_rows() <= 10, "Pipeline should return at most 10 rows");
    assert!(results[0].num_rows() > 0, "Pipeline should return some rows");
    assert_eq!(results[0].num_columns(), 5, "Should have 5 columns");
    
    Ok(())
}

#[tokio::test]
async fn test_error_handling() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Test invalid SQL
    let result = engine.sql("SELECT * FROM non_existent_table").await;
    assert!(result.is_err(), "Should error on non-existent table");
    
    // Test invalid column
    let df = engine.read_parquet(NYC_PARQUET_PATH).await?;
    let result = df.filter(col("non_existent_column").eq(lit(1)));
    assert!(result.is_err(), "Should error on non-existent column");
    
    Ok(())
}

#[tokio::test]
async fn test_empty_operations() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Test with empty dataframe
    // Note: DataFusion's read_empty() creates a DataFrame with 1 row of null values
    let empty_df = engine.read_empty()?;
    let count = empty_df.count().await?;
    assert_eq!(count, 1, "DataFusion's empty dataframe has 1 row of nulls");
    
    Ok(())
}

#[tokio::test]
async fn test_multiple_udfs() -> Result<()> {
    let engine = create_test_engine().await?;
    
    // Register multiple UDFs
    engine.create_scalar_udf(
        "double",
        vec![DataType::Float64],
        DataType::Float64,
        |args| {
            let input = args[0].as_any().downcast_ref::<Float64Array>().unwrap();
            let output: Float64Array = input.iter()
                .map(|v| v.map(|x| x * 2.0))
                .collect();
            Ok(Arc::new(output) as ArrayRef)
        },
    );
    
    engine.create_scalar_udf(
        "triple",
        vec![DataType::Float64],
        DataType::Float64,
        |args| {
            let input = args[0].as_any().downcast_ref::<Float64Array>().unwrap();
            let output: Float64Array = input.iter()
                .map(|v| v.map(|x| x * 3.0))
                .collect();
            Ok(Arc::new(output) as ArrayRef)
        },
    );
    
    // Use both UDFs in a single query
    let df = engine.sql("
        SELECT 
            fare_amount,
            double(fare_amount) as doubled,
            triple(fare_amount) as tripled
        FROM nyc 
        WHERE fare_amount IS NOT NULL
        LIMIT 5
    ").await?;
    
    let results = df.collect().await?;
    assert_eq!(results[0].num_columns(), 3, "Should have 3 columns");
    
    let fare = results[0].column(0).as_any().downcast_ref::<Float64Array>().unwrap();
    let doubled = results[0].column(1).as_any().downcast_ref::<Float64Array>().unwrap();
    let tripled = results[0].column(2).as_any().downcast_ref::<Float64Array>().unwrap();
    
    for i in 0..fare.len() {
        if !fare.is_null(i) {
            assert!((doubled.value(i) - fare.value(i) * 2.0).abs() < 0.001);
            assert!((tripled.value(i) - fare.value(i) * 3.0).abs() < 0.001);
        }
    }
    
    Ok(())
}