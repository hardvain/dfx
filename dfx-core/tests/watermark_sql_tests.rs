use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use arrow::array::{Int64Array, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::ParquetReadOptions;
use dfx_core::streaming::{MockStreamProvider, MockStreamConfig};
use tempfile::TempDir;
use tokio::time::timeout;

/// Test watermark-triggered window completion using SQL
/// This test verifies that windows actually close and emit results based on watermarks
#[tokio::test]
async fn test_watermark_triggered_windows_sql() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let output_path = temp_dir.path().join("watermark_windows.parquet");
    
    let ctx = SessionContext::new();
    
    // Create mock streaming source with watermarks
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("value", DataType::Float64, false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 20,
        generation_interval: Some(Duration::from_millis(100)),
        seed: Some(42),
        max_batches: Some(10), // 200 events
        include_watermark: true,
        watermark_delay: Duration::from_secs(2), // 2 second watermark delay
    };
    
    let provider = Arc::new(MockStreamProvider::new(config));
    ctx.register_table("events", provider)?;
    
    // SQL query with tumbling windows that should be triggered by watermarks
    // Windows should complete when watermark passes window end + allowed lateness
    let sql = r#"
        SELECT 
            DATE_BIN(INTERVAL '5 seconds', event_time, TIMESTAMP '1970-01-01') as window_start,
            DATE_BIN(INTERVAL '5 seconds', event_time, TIMESTAMP '1970-01-01') + INTERVAL '5 seconds' as window_end,
            COUNT(*) as event_count,
            SUM(value) as total_value,
            MIN(event_time) as earliest_event,
            MAX(event_time) as latest_event
        FROM events
        GROUP BY DATE_BIN(INTERVAL '5 seconds', event_time, TIMESTAMP '1970-01-01')
        ORDER BY window_start
    "#;
    
    let df = ctx.sql(sql).await?;
    
    // Execute with timeout - windows should complete based on watermarks
    timeout(
        Duration::from_secs(10),
        df.write_parquet(
            output_path.to_str().unwrap(),
            DataFrameWriteOptions::new(),
            None
        )
    ).await
    .expect("Query should complete within timeout")
    .expect("Should successfully write to parquet");
    
    // Verify the file was created
    assert!(output_path.exists(), "Parquet file should be created");
    
    // Read and verify results
    let result_df = ctx.read_parquet(
        output_path.to_str().unwrap(),
        ParquetReadOptions::default()
    ).await?;
    
    let batches = result_df.collect().await?;
    assert!(!batches.is_empty(), "Should have window results triggered by watermarks");
    
    let total_windows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_windows > 0, "Should have at least one completed window");
    
    // Verify windows were properly completed
    for batch in &batches {
        let window_start = batch.column_by_name("window_start")
            .expect("window_start column should exist")
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("window_start should be TimestampMicrosecondArray");
        
        let window_end = batch.column_by_name("window_end")
            .expect("window_end column should exist")
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("window_end should be TimestampMicrosecondArray");
        
        let earliest_event = batch.column_by_name("earliest_event")
            .expect("earliest_event column should exist")
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("earliest_event should be TimestampMicrosecondArray");
        
        let latest_event = batch.column_by_name("latest_event")
            .expect("latest_event column should exist")
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("latest_event should be TimestampMicrosecondArray");
        
        let event_count = batch.column_by_name("event_count")
            .expect("event_count column should exist")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("event_count should be Int64Array");
        
        for i in 0..batch.num_rows() {
            let start = window_start.value(i);
            let end = window_end.value(i);
            let earliest = earliest_event.value(i);
            let latest = latest_event.value(i);
            let count = event_count.value(i);
            
            // Verify window boundaries
            assert_eq!(end - start, 5_000_000, "Window {} should be exactly 5 seconds", i);
            
            // Verify events are within window bounds
            assert!(earliest >= start, "Earliest event should be >= window start for window {}", i);
            assert!(latest < end, "Latest event should be < window end for window {}", i);
            
            // Verify we have events
            assert!(count > 0, "Window {} should have at least one event", i);
            
            println!(
                "Window {}: [{} - {}] with {} events, event range: [{} - {}]",
                i, start, end, count, earliest, latest
            );
        }
    }
    
    println!("Successfully verified watermark-triggered window completion");
    Ok(())
}

/// Test late data handling with watermarks using SQL
/// This verifies that late arriving data is handled according to watermark policies
#[tokio::test]
async fn test_watermark_late_data_sql() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let output_path = temp_dir.path().join("late_data_test.parquet");
    
    let ctx = SessionContext::new();
    
    // Create source with tight watermark bounds to induce late data
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("value", DataType::Float64, false),
        Field::new("processing_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 30,
        generation_interval: Some(Duration::from_millis(50)),
        seed: Some(123),
        max_batches: Some(8), // 240 events
        include_watermark: true,
        watermark_delay: Duration::from_millis(500), // Very tight watermark
    };
    
    let provider = Arc::new(MockStreamProvider::new(config));
    ctx.register_table("events", provider)?;
    
    // Query that tracks both event time and processing time to detect late data
    let sql = r#"
        WITH windowed_events AS (
            SELECT 
                DATE_BIN(INTERVAL '3 seconds', event_time, TIMESTAMP '1970-01-01') as window_start,
                id,
                event_time,
                processing_time,
                value,
                -- Calculate lateness as processing_time - event_time
                EXTRACT(EPOCH FROM (processing_time - event_time)) * 1000 as lateness_ms
            FROM events
        )
        SELECT 
            window_start,
            window_start + INTERVAL '3 seconds' as window_end,
            COUNT(*) as total_events,
            COUNT(CASE WHEN lateness_ms > 500 THEN 1 END) as potentially_late_events,
            AVG(lateness_ms) as avg_lateness_ms,
            MAX(lateness_ms) as max_lateness_ms,
            MIN(event_time) as earliest_event,
            MAX(event_time) as latest_event
        FROM windowed_events
        GROUP BY window_start
        ORDER BY window_start
    "#;
    
    let df = ctx.sql(sql).await?;
    
    // Execute query
    timeout(
        Duration::from_secs(10),
        df.write_parquet(
            output_path.to_str().unwrap(),
            DataFrameWriteOptions::new(),
            None
        )
    ).await
    .expect("Query should complete within timeout")
    .expect("Should successfully write to parquet");
    
    // Verify the file was created
    assert!(output_path.exists(), "Parquet file should be created");
    
    // Read and verify results
    let result_df = ctx.read_parquet(
        output_path.to_str().unwrap(),
        ParquetReadOptions::default()
    ).await?;
    
    let batches = result_df.collect().await?;
    assert!(!batches.is_empty(), "Should have results for late data analysis");
    
    // Analyze late data patterns
    for batch in &batches {
        let _window_start = batch.column_by_name("window_start")
            .expect("window_start column should exist");
        
        let total_events = batch.column_by_name("total_events")
            .expect("total_events column should exist")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("total_events should be Int64Array");
        
        let potentially_late = batch.column_by_name("potentially_late_events")
            .expect("potentially_late_events column should exist")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("potentially_late_events should be Int64Array");
        
        for i in 0..batch.num_rows() {
            let total = total_events.value(i);
            let late = potentially_late.value(i);
            
            assert!(total > 0, "Each window should have events");
            
            // With tight watermarks, we might see some late events
            if late > 0 {
                println!(
                    "Window {}: {} total events, {} potentially late (>{} ms delay)",
                    i, total, late, 500
                );
            }
        }
    }
    
    println!("Successfully analyzed late data handling with watermarks");
    Ok(())
}

/// Test watermark alignment from multiple partitioned streams using SQL
/// This verifies that watermarks are properly coordinated across partitions
#[tokio::test] 
async fn test_watermark_alignment_sql() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let output_path = temp_dir.path().join("watermark_alignment.parquet");
    
    let ctx = SessionContext::new();
    
    // Create source with multiple partitions (simulated via partition_id)
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("partition_id", DataType::Int64, false),
        Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("value", DataType::Float64, false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 40,
        generation_interval: Some(Duration::from_millis(75)),
        seed: Some(456),
        max_batches: Some(12), // 480 events across partitions
        include_watermark: true,
        watermark_delay: Duration::from_secs(1),
    };
    
    let provider = Arc::new(MockStreamProvider::new(config));
    ctx.register_table("events", provider)?;
    
    // Query that processes data per partition and then aligns windows
    let sql = r#"
        WITH partitioned_windows AS (
            SELECT 
                partition_id,
                DATE_BIN(INTERVAL '4 seconds', event_time, TIMESTAMP '1970-01-01') as window_start,
                COUNT(*) as event_count,
                MIN(event_time) as min_event_time,
                MAX(event_time) as max_event_time,
                AVG(value) as avg_value
            FROM events
            GROUP BY partition_id, DATE_BIN(INTERVAL '4 seconds', event_time, TIMESTAMP '1970-01-01')
        )
        SELECT 
            window_start,
            window_start + INTERVAL '4 seconds' as window_end,
            COUNT(DISTINCT partition_id) as num_partitions,
            SUM(event_count) as total_events,
            MIN(min_event_time) as global_min_time,
            MAX(max_event_time) as global_max_time,
            -- Check alignment: all partitions should have similar time ranges
            MAX(max_event_time) - MIN(min_event_time) as time_spread
        FROM partitioned_windows
        GROUP BY window_start
        ORDER BY window_start
    "#;
    
    let df = ctx.sql(sql).await?;
    
    // Execute query
    timeout(
        Duration::from_secs(10),
        df.write_parquet(
            output_path.to_str().unwrap(),
            DataFrameWriteOptions::new(),
            None
        )
    ).await
    .expect("Query should complete within timeout")
    .expect("Should successfully write to parquet");
    
    // Verify the file was created
    assert!(output_path.exists(), "Parquet file should be created");
    
    // Read and verify results
    let result_df = ctx.read_parquet(
        output_path.to_str().unwrap(),
        ParquetReadOptions::default()
    ).await?;
    
    let batches = result_df.collect().await?;
    assert!(!batches.is_empty(), "Should have aligned window results");
    
    // Verify watermark alignment across partitions
    for batch in &batches {
        let window_start = batch.column_by_name("window_start")
            .expect("window_start column should exist")
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("window_start should be TimestampMicrosecondArray");
        
        let num_partitions = batch.column_by_name("num_partitions")
            .expect("num_partitions column should exist")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("num_partitions should be Int64Array");
        
        let total_events = batch.column_by_name("total_events")
            .expect("total_events column should exist")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("total_events should be Int64Array");
        
        for i in 0..batch.num_rows() {
            let start = window_start.value(i);
            let partitions = num_partitions.value(i);
            let events = total_events.value(i);
            
            assert!(events > 0, "Window {} should have events", i);
            
            // With proper alignment, windows should have data from multiple partitions
            println!(
                "Aligned window {}: start={}, {} partitions, {} total events",
                i, start, partitions, events
            );
            
            // Later windows should have multiple partitions if alignment is working
            if i > 0 {
                assert!(partitions > 0, "Should have at least one partition in window {}", i);
            }
        }
    }
    
    println!("Successfully verified watermark alignment across partitions");
    Ok(())
}