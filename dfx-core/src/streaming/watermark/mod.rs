use std::time::Duration;

pub mod generator;
pub mod assigner;
pub mod propagation;

pub use generator::{
    WatermarkGenerator, WatermarkStrategy,
    BoundedOutOfOrdernessGenerator, AscendingTimestampsGenerator,
    PeriodicGenerator, TimestampExtractor,
};
pub use assigner::WatermarkAssignerExec;
pub use propagation::{extract_watermark, attach_watermark, WatermarkAligner, AlignmentStrategy};

/// Watermark representation
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Watermark {
    /// Event time watermark (milliseconds since epoch)
    EventTime(i64),
    /// No more data will arrive (end of stream)
    MaxWatermark,
}

impl Watermark {
    /// Get the timestamp value, returns i64::MAX for MaxWatermark
    pub fn timestamp(&self) -> i64 {
        match self {
            Watermark::EventTime(ts) => *ts,
            Watermark::MaxWatermark => i64::MAX,
        }
    }
    
    /// Check if this is the max watermark
    pub fn is_max(&self) -> bool {
        matches!(self, Watermark::MaxWatermark)
    }
    
    /// Create from optional timestamp
    pub fn from_timestamp(ts: Option<i64>) -> Self {
        match ts {
            Some(ts) => Watermark::EventTime(ts),
            None => Watermark::MaxWatermark,
        }
    }
}

/// Configuration for watermark behavior
#[derive(Debug, Clone)]
pub struct WatermarkConfig {
    /// Column containing event timestamps
    pub timestamp_column: String,
    
    /// Watermark generation strategy
    pub strategy: WatermarkStrategy,
    
    /// How often to emit periodic watermarks (if using periodic strategy)
    pub periodic_interval: Option<Duration>,
    
    /// Maximum time to wait for late data
    pub allowed_lateness: Duration,
    
    /// How to handle late data
    pub late_data_handling: LateDataHandling,
}

impl Default for WatermarkConfig {
    fn default() -> Self {
        Self {
            timestamp_column: "timestamp".to_string(),
            strategy: WatermarkStrategy::BoundedOutOfOrderness {
                max_delay: Duration::from_secs(5),
            },
            periodic_interval: Some(Duration::from_millis(200)),
            allowed_lateness: Duration::from_secs(60),
            late_data_handling: LateDataHandling::Drop,
        }
    }
}

/// How to handle data that arrives after the watermark
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LateDataHandling {
    /// Drop late data silently
    Drop,
    /// Send late data to a side output
    SideOutput,
    /// Recompute results including late data
    Recompute,
}

/// Track watermark progress across the system
#[derive(Debug, Clone)]
pub struct WatermarkContext {
    /// Current watermark value
    pub current_watermark: Watermark,
    
    /// Number of events processed
    pub events_processed: u64,
    
    /// Number of late events dropped
    pub late_events_dropped: u64,
    
    /// Number of watermarks emitted
    pub watermarks_emitted: u64,
    
    /// Maximum event time seen
    pub max_event_time: Option<i64>,
    
    /// Minimum event time seen
    pub min_event_time: Option<i64>,
}

impl Default for WatermarkContext {
    fn default() -> Self {
        Self {
            current_watermark: Watermark::EventTime(i64::MIN),
            events_processed: 0,
            late_events_dropped: 0,
            watermarks_emitted: 0,
            max_event_time: None,
            min_event_time: None,
        }
    }
}

impl WatermarkContext {
    /// Update context with a new event timestamp
    pub fn observe_event(&mut self, timestamp: i64) {
        self.events_processed += 1;
        
        self.max_event_time = Some(match self.max_event_time {
            Some(max) => max.max(timestamp),
            None => timestamp,
        });
        
        self.min_event_time = Some(match self.min_event_time {
            Some(min) => min.min(timestamp),
            None => timestamp,
        });
    }
    
    /// Update the current watermark
    pub fn update_watermark(&mut self, watermark: Watermark) -> bool {
        if watermark > self.current_watermark {
            self.current_watermark = watermark;
            self.watermarks_emitted += 1;
            true
        } else {
            false
        }
    }
    
    /// Check if an event is late based on current watermark and allowed lateness
    pub fn is_late(&self, event_time: i64, allowed_lateness: Duration) -> bool {
        let watermark_ts = self.current_watermark.timestamp();
        event_time < watermark_ts - allowed_lateness.as_millis() as i64
    }
    
    /// Record a late event
    pub fn record_late_event(&mut self) {
        self.late_events_dropped += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_watermark_ordering() {
        let w1 = Watermark::EventTime(1000);
        let w2 = Watermark::EventTime(2000);
        let w3 = Watermark::MaxWatermark;
        
        assert!(w1 < w2);
        assert!(w2 < w3);
        assert!(w1 < w3);
    }
    
    #[test]
    fn test_watermark_context() {
        let mut ctx = WatermarkContext::default();
        
        // Observe some events
        ctx.observe_event(1000);
        ctx.observe_event(2000);
        ctx.observe_event(1500);
        
        assert_eq!(ctx.events_processed, 3);
        assert_eq!(ctx.max_event_time, Some(2000));
        assert_eq!(ctx.min_event_time, Some(1000));
        
        // Update watermark
        assert!(ctx.update_watermark(Watermark::EventTime(1800)));
        assert_eq!(ctx.watermarks_emitted, 1);
        
        // Check late event detection
        assert!(ctx.is_late(1000, Duration::from_millis(500)));
        assert!(!ctx.is_late(1500, Duration::from_millis(500)));
    }
}