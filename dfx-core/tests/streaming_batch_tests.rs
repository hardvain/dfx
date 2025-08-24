use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use arrow::array::{Float64Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::*;
use tempfile::tempdir;

use dfx_core::streaming::{MockStreamProvider, MockStreamConfig};

/// Tests that work with bounded mock streams (max_batches set)
/// These can use aggregations and sorting since the stream is finite

#[tokio::test]
async fn test_bounded_stream_with_aggregation() -> Result<()> {
    // Create schema for aggregation test with bounded stream
    let schema = Arc::new(Schema::new(vec![
        Field::new("device_id", DataType::Int64, false),
        Field::new("metric_value", DataType::Float64, false),
        Field::new("category", DataType::Utf8, false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 200,
        generation_interval: None, // No delay for faster test
        seed: Some(123),
        max_batches: Some(5), // BOUNDED: 1000 total rows
        include_watermark: false,
        ..Default::default()
    };
    
    let provider = MockStreamProvider::new(config);
    let ctx = SessionContext::new();
    ctx.register_table("metrics", Arc::new(provider))?;
    
    // Perform aggregation query - this works because stream is bounded
    let df = ctx.sql(
        "SELECT 
            category,
            COUNT(*) as count,
            AVG(metric_value) as avg_value,
            MIN(metric_value) as min_value,
            MAX(metric_value) as max_value,
            SUM(metric_value) as sum_value
        FROM metrics
        GROUP BY category
        ORDER BY category"
    ).await?;
    
    let batches = df.collect().await?;
    
    // Verify aggregation results
    assert!(!batches.is_empty(), "Should have aggregation results");
    
    // Check that we have results for each category
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows > 0, "Should have aggregation groups");
    assert!(total_rows <= 5, "Should have at most 5 categories (A-E)");
    
    // Verify aggregation columns exist
    let schema = batches[0].schema();
    assert_eq!(schema.fields().len(), 6);
    assert_eq!(schema.field(0).name(), "category");
    assert_eq!(schema.field(1).name(), "count");
    assert_eq!(schema.field(2).name(), "avg_value");
    
    // Verify count values are reasonable
    for batch in &batches {
        let count_array = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..count_array.len() {
            let count = count_array.value(i);
            assert!(count > 0, "Each category should have at least one value");
            assert!(count <= 1000, "Count should not exceed total rows");
        }
    }
    
    Ok(())
}

#[tokio::test]
async fn test_bounded_stream_with_sorting() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Float64, false),
        Field::new("category", DataType::Utf8, false),
    ]));
    
    let config = MockStreamConfig {
        schema,
        batch_size: 100,
        generation_interval: None,
        seed: Some(42),
        max_batches: Some(3), // BOUNDED: 300 rows
        include_watermark: false,
        ..Default::default()
    };
    
    let provider = MockStreamProvider::new(config);
    let ctx = SessionContext::new();
    ctx.register_table("sorted_data", Arc::new(provider))?;
    
    // Sorting works on bounded streams
    let df = ctx.sql(
        "SELECT id, value, category
         FROM sorted_data
         WHERE value > 200.0
         ORDER BY value DESC
         LIMIT 50"
    ).await?;
    
    let batches = df.collect().await?;
    assert!(!batches.is_empty());
    
    // Verify sorting by checking that values are descending
    let mut prev_value = f64::INFINITY;
    for batch in &batches {
        let value_array = batch.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..value_array.len() {
            let value = value_array.value(i);
            assert!(value <= prev_value, "Values should be in descending order");
            prev_value = value;
        }
    }
    
    Ok(())
}

#[tokio::test]
async fn test_bounded_stream_window_functions() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("group_id", DataType::Int64, false),
        Field::new("value", DataType::Float64, false),
    ]));
    
    let config = MockStreamConfig {
        schema,
        batch_size: 100,
        generation_interval: None,
        seed: Some(456),
        max_batches: Some(3), // BOUNDED: 300 rows
        include_watermark: false,
        ..Default::default()
    };
    
    let provider = MockStreamProvider::new(config);
    let ctx = SessionContext::new();
    ctx.register_table("windowed_data", Arc::new(provider))?;
    
    // Window functions work on bounded streams
    let df = ctx.sql(
        "SELECT 
            id,
            group_id,
            value,
            ROW_NUMBER() OVER (PARTITION BY group_id ORDER BY value DESC) as row_num,
            RANK() OVER (PARTITION BY group_id ORDER BY value DESC) as rank,
            AVG(value) OVER (PARTITION BY group_id) as avg_per_group
        FROM windowed_data
        ORDER BY group_id, row_num
        LIMIT 50"
    ).await?;
    
    let batches = df.collect().await?;
    
    // Verify window function results
    assert!(!batches.is_empty());
    let schema = batches[0].schema();
    assert_eq!(schema.fields().len(), 6);
    assert_eq!(schema.field(3).name(), "row_num");
    assert_eq!(schema.field(4).name(), "rank");
    assert_eq!(schema.field(5).name(), "avg_per_group");
    
    // Check that row numbers start from 1
    for batch in &batches {
        // ROW_NUMBER returns UInt64 in DataFusion
        if let Some(row_num_array) = batch.column(3).as_any().downcast_ref::<arrow::array::UInt64Array>() {
            for i in 0..row_num_array.len() {
                let row_num = row_num_array.value(i);
                assert!(row_num >= 1, "Row number should start from 1");
            }
        } else if let Some(row_num_array) = batch.column(3).as_any().downcast_ref::<Int64Array>() {
            for i in 0..row_num_array.len() {
                let row_num = row_num_array.value(i);
                assert!(row_num >= 1, "Row number should start from 1");
            }
        } else {
            panic!("Row number column has unexpected type: {:?}", batch.column(3).data_type());
        }
    }
    
    Ok(())
}

#[tokio::test]
async fn test_streaming_filter_and_projection() -> Result<()> {
    // This test demonstrates what DOES work with unbounded streams:
    // - Filtering
    // - Projection
    // - Simple transformations
    // - LIMIT (converts unbounded to bounded)
    
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("timestamp", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("temperature", DataType::Float64, false),
        Field::new("sensor_type", DataType::Utf8, false),
        Field::new("is_active", DataType::Boolean, false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 100,
        generation_interval: Some(Duration::from_millis(10)),
        seed: Some(42),
        max_batches: None, // UNBOUNDED stream
        include_watermark: true,
        watermark_delay: Duration::from_millis(100),
    };
    
    let provider = MockStreamProvider::new(config);
    let ctx = SessionContext::new();
    ctx.register_table("sensor_stream", Arc::new(provider))?;
    
    // This query works on unbounded streams because:
    // - It only uses filtering and projection
    // - LIMIT converts it to bounded
    // - No sorting, aggregation, or window functions
    let df = ctx.sql(
        "SELECT 
            id,
            timestamp,
            temperature * 1.8 + 32.0 as temperature_fahrenheit,
            sensor_type
        FROM sensor_stream
        WHERE is_active = true 
          AND temperature > 100.0
        LIMIT 200"
    ).await?;
    
    let batches = df.collect().await?;
    
    // Verify results
    assert!(!batches.is_empty(), "Should have collected some batches");
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows > 0, "Should have some rows after filtering");
    assert!(total_rows <= 200, "Should respect LIMIT clause");
    
    // Verify the schema of results
    let result_schema = batches[0].schema();
    assert_eq!(result_schema.fields().len(), 4);
    assert_eq!(result_schema.field(0).name(), "id");
    assert_eq!(result_schema.field(1).name(), "timestamp");
    assert_eq!(result_schema.field(2).name(), "temperature_fahrenheit");
    assert_eq!(result_schema.field(3).name(), "sensor_type");
    
    // Verify filtering worked
    for batch in &batches {
        // Temperature should be converted to Fahrenheit
        let temp_array = batch.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..temp_array.len() {
            let temp_f = temp_array.value(i);
            // Original temperature > 100, so Fahrenheit should be > 212
            assert!(temp_f > 212.0, "Temperature should be > 212°F (100°C converted)");
        }
    }
    
    Ok(())
}

#[tokio::test]
async fn test_csv_write_and_read() -> Result<()> {
    // Test CSV writing with a bounded stream for predictable results
    let temp_dir = tempdir()?;
    let csv_path = temp_dir.path().join("output.csv");
    
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Float64, false),
        Field::new("label", DataType::Utf8, false),
    ]));
    
    let config = MockStreamConfig {
        schema,
        batch_size: 50,
        generation_interval: None,
        seed: Some(999),
        max_batches: Some(2), // BOUNDED: exactly 100 rows
        include_watermark: false,
        ..Default::default()
    };
    
    let provider = MockStreamProvider::new(config);
    let ctx = SessionContext::new();
    ctx.register_table("csv_test", Arc::new(provider))?;
    
    // Simple query without sorting
    let df = ctx.sql("SELECT * FROM csv_test").await?;
    
    // Collect to verify row count
    let batches = df.clone().collect().await?;
    let original_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(original_rows, 100, "Should have exactly 100 rows");
    
    // Write to CSV
    df.write_csv(csv_path.to_str().unwrap(), DataFrameWriteOptions::new(), None).await?;
    
    // Verify CSV file was created
    assert!(csv_path.exists(), "CSV file should exist");
    
    // Read back the CSV
    let csv_read_options = CsvReadOptions::new()
        .has_header(true);
    let csv_df = ctx.read_csv(csv_path.to_str().unwrap(), csv_read_options).await?;
    let csv_batches = csv_df.collect().await?;
    let csv_rows: usize = csv_batches.iter().map(|b| b.num_rows()).sum();
    
    // For bounded streams, row counts should match exactly
    println!("Original rows: {}, CSV rows: {}", original_rows, csv_rows);
    assert_eq!(csv_rows, original_rows, "CSV should have same number of rows");
    
    Ok(())
}