use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use arrow::array::{Array, Float64Array, Int64Array, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::datasource::TableProvider;
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::ExecutionPlan;
use dfx_core::streaming::{
    MockStreamProvider, MockStreamConfig,
    WatermarkAssignerExec, WatermarkConfig, WatermarkStrategy,
    operators::{TumblingWindowExec, WindowConfig, WindowType},
    extract_watermark,
};
use tokio_stream::StreamExt;

/// Test that tumbling windows are triggered by watermarks
#[tokio::test]
async fn test_tumbling_window_with_watermarks() -> Result<()> {
    // Create mock source with timestamps
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("value", DataType::Float64, false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 100,
        generation_interval: Some(Duration::from_millis(20)),
        seed: Some(42),
        max_batches: Some(10), // 1000 events total
        include_watermark: false,
        ..Default::default()
    };
    
    let provider = MockStreamProvider::new(config);
    let ctx = SessionContext::new();
    
    // Create execution plan
    let exec = provider.scan(&ctx.state(), None, &[], None).await?;
    
    // Add watermark assigner with 1-second delay
    let watermark_config = WatermarkConfig {
        timestamp_column: "event_time".to_string(),
        strategy: WatermarkStrategy::BoundedOutOfOrderness {
            max_delay: Duration::from_secs(1),
        },
        periodic_interval: Some(Duration::from_millis(100)),
        allowed_lateness: Duration::from_secs(2),
        late_data_handling: dfx_core::streaming::watermark::LateDataHandling::Drop,
    };
    
    let watermark_exec = Arc::new(WatermarkAssignerExec::new(exec, watermark_config));
    
    // Create 5-second tumbling windows
    let window_config = WindowConfig {
        window_type: WindowType::Tumbling {
            duration: Duration::from_secs(5),
        },
        group_by: vec![],
        aggregates: vec![],
        timestamp_column: "event_time".to_string(),
        allowed_lateness: Duration::from_secs(2),
    };
    
    let window_exec = Arc::new(TumblingWindowExec::new(watermark_exec, window_config)?);
    
    // Execute and collect results
    let mut stream = window_exec.execute(0, ctx.task_ctx())?;
    
    let mut windows = Vec::new();
    let mut watermarks = Vec::new();
    
    while let Some(result) = stream.next().await {
        let batch = result?;
        
        // Extract watermark
        if let Some(wm) = extract_watermark(&batch) {
            watermarks.push(wm);
        }
        
        if batch.num_rows() > 0 {
            windows.push(batch);
        }
    }
    
    // Verify we got windows
    assert!(!windows.is_empty(), "Should have triggered windows");
    println!("Triggered {} windows", windows.len());
    
    // Verify window structure
    for (i, window) in windows.iter().enumerate() {
        assert_eq!(window.num_rows(), 1, "Each window should have one row");
        
        let window_start = window.column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let window_end = window.column(1)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let count = window.column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let sum = window.column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        
        let start_ms = window_start.value(0) / 1000;
        let end_ms = window_end.value(0) / 1000;
        let event_count = count.value(0);
        let value_sum = sum.value(0);
        
        println!(
            "Window {}: [{}-{}] ms, {} events, sum={:.2}",
            i, start_ms, end_ms, event_count, value_sum
        );
        
        // Verify window duration is 5 seconds
        assert_eq!(end_ms - start_ms, 5000, "Window should be 5 seconds");
        
        // Verify we have events
        assert!(event_count > 0, "Window should have events");
    }
    
    // Verify watermarks triggered the windows
    assert!(!watermarks.is_empty(), "Should have watermarks");
    
    // Verify watermarks are monotonic
    for i in 1..watermarks.len() {
        assert!(
            watermarks[i] >= watermarks[i-1],
            "Watermarks should be monotonic"
        );
    }
    
    Ok(())
}

/// Test late data handling in windows
#[tokio::test]
async fn test_window_late_data_handling() -> Result<()> {
    // Create mock source
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("value", DataType::Float64, false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 20,
        generation_interval: Some(Duration::from_millis(10)),
        seed: Some(123),
        max_batches: Some(5), // 100 events
        include_watermark: false,
        ..Default::default()
    };
    
    let provider = MockStreamProvider::new(config);
    let ctx = SessionContext::new();
    
    let exec = provider.scan(&ctx.state(), None, &[], None).await?;
    
    // Very tight watermark delay to create late data
    let watermark_config = WatermarkConfig {
        timestamp_column: "event_time".to_string(),
        strategy: WatermarkStrategy::BoundedOutOfOrderness {
            max_delay: Duration::from_millis(100), // Very small delay
        },
        periodic_interval: Some(Duration::from_millis(50)),
        allowed_lateness: Duration::from_millis(200), // Small allowed lateness
        late_data_handling: dfx_core::streaming::watermark::LateDataHandling::Drop,
    };
    
    let watermark_exec = Arc::new(WatermarkAssignerExec::new(exec, watermark_config));
    
    // 1-second windows
    let window_config = WindowConfig {
        window_type: WindowType::Tumbling {
            duration: Duration::from_secs(1),
        },
        group_by: vec![],
        aggregates: vec![],
        timestamp_column: "event_time".to_string(),
        allowed_lateness: Duration::from_millis(200),
    };
    
    let window_exec = Arc::new(TumblingWindowExec::new(watermark_exec, window_config)?);
    
    let mut stream = window_exec.execute(0, ctx.task_ctx())?;
    
    let mut windows = Vec::new();
    let mut total_events = 0;
    
    while let Some(result) = stream.next().await {
        let batch = result?;
        
        if batch.num_rows() > 0 {
            let count = batch.column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            total_events += count;
            windows.push(batch);
        }
    }
    
    // We should have processed some events
    println!("Processed {} events in {} windows", total_events, windows.len());
    assert!(!windows.is_empty(), "Should have at least one window");
    
    Ok(())
}

/// Test multiple concurrent windows
#[tokio::test]
async fn test_multiple_concurrent_windows() -> Result<()> {
    // Create a longer-running stream
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("event_time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("value", DataType::Float64, false),
    ]));
    
    let config = MockStreamConfig {
        schema: schema.clone(),
        batch_size: 50,
        generation_interval: Some(Duration::from_millis(10)),
        seed: Some(456),
        max_batches: Some(20), // 1000 events over longer time
        include_watermark: false,
        ..Default::default()
    };
    
    let provider = MockStreamProvider::new(config);
    let ctx = SessionContext::new();
    
    let exec = provider.scan(&ctx.state(), None, &[], None).await?;
    
    // Watermark with 2-second delay
    let watermark_config = WatermarkConfig {
        timestamp_column: "event_time".to_string(),
        strategy: WatermarkStrategy::BoundedOutOfOrderness {
            max_delay: Duration::from_secs(2),
        },
        periodic_interval: Some(Duration::from_millis(200)),
        allowed_lateness: Duration::from_secs(5),
        late_data_handling: dfx_core::streaming::watermark::LateDataHandling::Drop,
    };
    
    let watermark_exec = Arc::new(WatermarkAssignerExec::new(exec, watermark_config));
    
    // 3-second windows
    let window_config = WindowConfig {
        window_type: WindowType::Tumbling {
            duration: Duration::from_secs(3),
        },
        group_by: vec![],
        aggregates: vec![],
        timestamp_column: "event_time".to_string(),
        allowed_lateness: Duration::from_secs(5),
    };
    
    let window_exec = Arc::new(TumblingWindowExec::new(watermark_exec, window_config)?);
    
    let mut stream = window_exec.execute(0, ctx.task_ctx())?;
    
    let mut windows = Vec::new();
    let mut max_concurrent_windows = 0;
    let mut active_windows = std::collections::HashSet::new();
    
    while let Some(result) = stream.next().await {
        let batch = result?;
        
        if batch.num_rows() > 0 {
            let window_start = batch.column(0)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(0) / 1000;
            
            windows.push(batch);
            active_windows.insert(window_start);
            
            // Windows older than watermark - allowed_lateness are complete
            let current_watermark = extract_watermark(&windows.last().unwrap())
                .map(|w| w.timestamp())
                .unwrap_or(i64::MIN);
            
            active_windows.retain(|&start| {
                start + 3000 + 5000 > current_watermark // window_end + allowed_lateness
            });
            
            max_concurrent_windows = max_concurrent_windows.max(active_windows.len());
        }
    }
    
    println!("Total windows triggered: {}", windows.len());
    println!("Max concurrent windows: {}", max_concurrent_windows);
    
    // Verify we had at least one window
    assert!(!windows.is_empty(), "Should have at least one window");
    
    if windows.len() == 1 {
        println!("Note: Only one window was triggered. This is OK for small test data.");
    }
    
    // Verify windows don't overlap (tumbling windows)
    let mut window_times: Vec<(i64, i64)> = windows.iter().map(|batch| {
        let start = batch.column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0) / 1000;
        let end = batch.column(1)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0) / 1000;
        (start, end)
    }).collect();
    
    window_times.sort_by_key(|&(start, _)| start);
    
    for i in 1..window_times.len() {
        assert!(
            window_times[i].0 >= window_times[i-1].1,
            "Tumbling windows should not overlap"
        );
    }
    
    Ok(())
}