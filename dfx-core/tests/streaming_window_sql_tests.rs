use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use arrow::array::{Int64Array, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::*;
use dfx_core::streaming::{MockStreamProvider, MockStreamConfig};
use tempfile::TempDir;
use tokio::time::timeout;

/// Test tumbling windows using SQL
#[tokio::test]
async fn test_tumbling_window_sql() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let output_path = temp_dir.path().join("tumbling_output.parquet");
    
    // Create session context
    let ctx = SessionContext::new();
    
    // Create mock streaming source
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("value", DataType::Float64, false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 100,
        generation_interval: Some(Duration::from_millis(10)),
        seed: Some(42),
        max_batches: Some(10), // 1000 events
        include_watermark: true, // Include watermarks
        watermark_delay: Duration::from_secs(1),
    };
    
    let provider = Arc::new(MockStreamProvider::new(config));
    
    // Register the streaming source as a table
    ctx.register_table("events", provider)?;
    
    // SQL query with tumbling window
    // Note: DataFusion's window functions work differently from streaming windows
    // We'll use time-based grouping to simulate tumbling windows
    let sql = r#"
        SELECT 
            DATE_BIN(INTERVAL '5 seconds', event_time, TIMESTAMP '1970-01-01') as window_start,
            DATE_BIN(INTERVAL '5 seconds', event_time, TIMESTAMP '1970-01-01') + INTERVAL '5 seconds' as window_end,
            COUNT(*) as event_count,
            SUM(value) as total_value,
            AVG(value) as avg_value,
            MIN(event_time) as first_event,
            MAX(event_time) as last_event
        FROM events
        GROUP BY DATE_BIN(INTERVAL '5 seconds', event_time, TIMESTAMP '1970-01-01')
        ORDER BY window_start
    "#;
    
    // Execute query and write to parquet
    let df = ctx.sql(sql).await?;
    
    // Write to parquet with timeout
    timeout(
        Duration::from_secs(5),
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
    
    // Read the parquet file back to verify results
    let result_df = ctx.read_parquet(
        output_path.to_str().unwrap(),
        ParquetReadOptions::default()
    ).await?;
    
    let batches = result_df.collect().await?;
    
    // Verify we have results
    assert!(!batches.is_empty(), "Should have window results");
    
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows > 0, "Should have at least one window");
    
    // Verify window structure for every batch
    for batch in &batches {
        let schema = batch.schema();
        assert!(schema.column_with_name("window_start").is_some(), "Should have window_start column");
        assert!(schema.column_with_name("window_end").is_some(), "Should have window_end column");
        assert!(schema.column_with_name("event_count").is_some(), "Should have event_count column");
        assert!(schema.column_with_name("total_value").is_some(), "Should have total_value column");
        
        // Check that windows are 5 seconds long for every row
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
        
        for i in 0..batch.num_rows() {
            let start = window_start.value(i);
            let end = window_end.value(i);
            let duration_ms = (end - start) / 1000; // Convert to milliseconds
            assert_eq!(duration_ms, 5000, "Window {} should be exactly 5 seconds", i);
        }
        
        // Verify event counts are positive
        let event_counts = batch.column_by_name("event_count")
            .expect("event_count column should exist")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("event_count should be Int64Array");
        
        for i in 0..batch.num_rows() {
            assert!(event_counts.value(i) > 0, "Window {} should have at least one event", i);
        }
    }
    
    Ok(())
}

/// Test sliding windows using SQL
#[tokio::test]
async fn test_sliding_window_sql() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let output_path = temp_dir.path().join("sliding_output.parquet");
    
    let ctx = SessionContext::new();
    
    // Create mock streaming source
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("value", DataType::Float64, false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 50,
        generation_interval: Some(Duration::from_millis(20)),
        seed: Some(123),
        max_batches: Some(8), // 400 events
        include_watermark: true,
        watermark_delay: Duration::from_millis(500),
    };
    
    let provider = Arc::new(MockStreamProvider::new(config));
    ctx.register_table("events", provider)?;
    
    // SQL for sliding windows - simpler approach using multiple DATE_BIN calls
    // Window size: 3 seconds, Slide: 1 second
    let sql = r#"
        WITH windows AS (
            -- Window 1: aligned to 1-second boundaries
            SELECT 
                DATE_BIN(INTERVAL '1 seconds', event_time, TIMESTAMP '1970-01-01') as window_start,
                event_time,
                value
            FROM events
            WHERE event_time >= DATE_BIN(INTERVAL '1 seconds', event_time, TIMESTAMP '1970-01-01')
              AND event_time < DATE_BIN(INTERVAL '1 seconds', event_time, TIMESTAMP '1970-01-01') + INTERVAL '3 seconds'
            
            UNION ALL
            
            -- Window 2: offset by 1 second
            SELECT 
                DATE_BIN(INTERVAL '1 seconds', event_time - INTERVAL '1 seconds', TIMESTAMP '1970-01-01') as window_start,
                event_time,
                value
            FROM events
            WHERE event_time >= DATE_BIN(INTERVAL '1 seconds', event_time - INTERVAL '1 seconds', TIMESTAMP '1970-01-01')
              AND event_time < DATE_BIN(INTERVAL '1 seconds', event_time - INTERVAL '1 seconds', TIMESTAMP '1970-01-01') + INTERVAL '3 seconds'
            
            UNION ALL
            
            -- Window 3: offset by 2 seconds
            SELECT 
                DATE_BIN(INTERVAL '1 seconds', event_time - INTERVAL '2 seconds', TIMESTAMP '1970-01-01') as window_start,
                event_time,
                value
            FROM events
            WHERE event_time >= DATE_BIN(INTERVAL '1 seconds', event_time - INTERVAL '2 seconds', TIMESTAMP '1970-01-01')
              AND event_time < DATE_BIN(INTERVAL '1 seconds', event_time - INTERVAL '2 seconds', TIMESTAMP '1970-01-01') + INTERVAL '3 seconds'
        )
        SELECT 
            window_start,
            window_start + INTERVAL '3 seconds' as window_end,
            COUNT(*) as event_count,
            SUM(value) as total_value,
            AVG(value) as avg_value
        FROM windows
        GROUP BY window_start
        ORDER BY window_start
    "#;
    
    let df = ctx.sql(sql).await?;
    
    // Write with timeout
    timeout(
        Duration::from_secs(5),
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
    assert!(!batches.is_empty(), "Should have sliding window results");
    
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows > 0, "Should have at least one sliding window");
    
    // Verify window structure for sliding windows
    for batch in &batches {
        let schema = batch.schema();
        assert!(schema.column_with_name("window_start").is_some(), "Should have window_start column");
        assert!(schema.column_with_name("window_end").is_some(), "Should have window_end column");
        assert!(schema.column_with_name("event_count").is_some(), "Should have event_count column");
        
        // Check that windows are 3 seconds long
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
        
        for i in 0..batch.num_rows() {
            let start = window_start.value(i);
            let end = window_end.value(i);
            let duration_ms = (end - start) / 1000;
            assert_eq!(duration_ms, 3000, "Sliding window {} should be exactly 3 seconds", i);
        }
    }
    
    Ok(())
}

/// Test session windows using SQL
#[tokio::test]
async fn test_session_window_sql() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let output_path = temp_dir.path().join("session_output.parquet");
    
    let ctx = SessionContext::new();
    
    // Create mock streaming source with gaps to create sessions
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("value", DataType::Float64, false),
        Field::new("user_id", DataType::Int64, false), // Add user_id for keyed sessions
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 30,
        generation_interval: Some(Duration::from_millis(100)), // Longer gaps
        seed: Some(456),
        max_batches: Some(5), // 150 events
        include_watermark: true,
        watermark_delay: Duration::from_secs(1),
    };
    
    let provider = Arc::new(MockStreamProvider::new(config));
    ctx.register_table("events", provider)?;
    
    // SQL for session windows - using LAG to detect gaps
    let sql = r#"
        WITH event_gaps AS (
            SELECT 
                id,
                event_time,
                value,
                user_id,
                LAG(event_time) OVER (PARTITION BY user_id ORDER BY event_time) as prev_event_time,
                CASE 
                    WHEN LAG(event_time) OVER (PARTITION BY user_id ORDER BY event_time) IS NULL THEN 1
                    WHEN event_time - LAG(event_time) OVER (PARTITION BY user_id ORDER BY event_time) > INTERVAL '2 seconds' THEN 1
                    ELSE 0
                END as is_session_start
            FROM events
        ),
        sessions AS (
            SELECT 
                id,
                event_time,
                value,
                user_id,
                SUM(is_session_start) OVER (PARTITION BY user_id ORDER BY event_time) as session_id
            FROM event_gaps
        )
        SELECT 
            user_id,
            session_id,
            MIN(event_time) as session_start,
            MAX(event_time) as session_end,
            COUNT(*) as event_count,
            SUM(value) as total_value,
            AVG(value) as avg_value
        FROM sessions
        GROUP BY user_id, session_id
        ORDER BY user_id, session_start
    "#;
    
    let df = ctx.sql(sql).await?;
    
    // Write with timeout
    timeout(
        Duration::from_secs(5),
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
    assert!(!batches.is_empty(), "Should have session window results");
    
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows > 0, "Should have at least one session");
    println!("Total session window results: {} sessions", total_rows);
    
    // Verify session windows structure and data
    for batch in &batches {
        let schema = batch.schema();
        assert!(schema.column_with_name("user_id").is_some(), "Should have user_id column");
        assert!(schema.column_with_name("session_id").is_some(), "Should have session_id column");
        assert!(schema.column_with_name("session_start").is_some(), "Should have session_start column");
        assert!(schema.column_with_name("session_end").is_some(), "Should have session_end column");
        assert!(schema.column_with_name("event_count").is_some(), "Should have event_count column");
        
        let session_start = batch.column_by_name("session_start")
            .expect("session_start column should exist")
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("session_start should be TimestampMicrosecondArray");
        let session_end = batch.column_by_name("session_end")
            .expect("session_end column should exist")
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("session_end should be TimestampMicrosecondArray");
        let event_count = batch.column_by_name("event_count")
            .expect("event_count column should exist")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("event_count should be Int64Array");
        
        // Verify all sessions have valid data
        for i in 0..batch.num_rows() {
            let start = session_start.value(i);
            let end = session_end.value(i);
            let count = event_count.value(i);
            
            assert!(end >= start, "Session end should be >= start for session {}", i);
            assert!(count > 0, "Session {} should have at least one event", i);
            
            // Sessions should not be longer than our gap threshold (2 seconds) between events
            // But the total session can be longer if events keep coming
            println!(
                "Session {}: duration {} ms, {} events",
                i, (end - start) / 1000, count
            );
        }
    }
    
    Ok(())
}

/// Test watermark propagation with SQL
#[tokio::test]
async fn test_watermark_with_sql() -> Result<()> {
    let temp_dir = TempDir::new()?;
    let output_path = temp_dir.path().join("watermark_output.parquet");
    
    let ctx = SessionContext::new();
    
    // Create mock streaming source with watermarks
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("value", DataType::Float64, false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 50,
        generation_interval: Some(Duration::from_millis(50)),
        seed: Some(789),
        max_batches: Some(6), // 300 events
        include_watermark: true,
        watermark_delay: Duration::from_millis(500), // 500ms watermark delay
    };
    
    let provider = Arc::new(MockStreamProvider::new(config));
    ctx.register_table("events", provider)?;
    
    // Query that would benefit from watermarks for triggering
    let sql = r#"
        SELECT 
            DATE_BIN(INTERVAL '2 seconds', event_time, TIMESTAMP '1970-01-01') as window_start,
            COUNT(*) as event_count,
            MIN(event_time) as min_time,
            MAX(event_time) as max_time,
            MAX(event_time) - MIN(event_time) as time_span
        FROM events
        GROUP BY DATE_BIN(INTERVAL '2 seconds', event_time, TIMESTAMP '1970-01-01')
        ORDER BY window_start
    "#;
    
    let df = ctx.sql(sql).await?;
    
    // Write with timeout
    timeout(
        Duration::from_secs(5),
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
    assert!(!batches.is_empty(), "Should have results with watermarks");
    
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows > 0, "Should have at least one window with watermarks");
    
    // Verify that events are properly windowed
    for batch in &batches {
        let schema = batch.schema();
        assert!(schema.column_with_name("window_start").is_some(), "Should have window_start column");
        assert!(schema.column_with_name("event_count").is_some(), "Should have event_count column");
        assert!(schema.column_with_name("min_time").is_some(), "Should have min_time column");
        assert!(schema.column_with_name("max_time").is_some(), "Should have max_time column");
        assert!(schema.column_with_name("time_span").is_some(), "Should have time_span column");
        
        let event_counts = batch.column_by_name("event_count")
            .expect("event_count column should exist")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("event_count should be Int64Array");
        
        let window_start = batch.column_by_name("window_start")
            .expect("window_start column should exist")
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("window_start should be TimestampMicrosecondArray");
        
        let min_time = batch.column_by_name("min_time")
            .expect("min_time column should exist")
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("min_time should be TimestampMicrosecondArray");
        
        let max_time = batch.column_by_name("max_time")
            .expect("max_time column should exist")
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("max_time should be TimestampMicrosecondArray");
        
        for i in 0..batch.num_rows() {
            let count = event_counts.value(i);
            let start = window_start.value(i);
            let min = min_time.value(i);
            let max = max_time.value(i);
            
            assert!(count > 0, "Window {} should have at least one event", i);
            assert!(min >= start, "Min time should be >= window start for window {}", i);
            assert!(max >= min, "Max time should be >= min time for window {}", i);
            assert!(max < start + 2_000_000, "Events should be within 2-second window for window {}", i);
        }
    }
    
    println!("Successfully processed streaming data with watermarks");
    
    Ok(())
}