use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Array, TimestampMicrosecondArray, TimestampMillisecondArray, Int64Array};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;

use super::Watermark;

/// Trait for extracting timestamps from records
pub trait TimestampExtractor: Send + Sync {
    /// Extract timestamp from a record batch at given row index
    fn extract_timestamp(&self, batch: &RecordBatch, row: usize) -> Option<i64>;
    
    /// Extract all timestamps from a batch
    fn extract_timestamps(&self, batch: &RecordBatch) -> Vec<Option<i64>>;
}

/// Default timestamp extractor that uses a named column
#[derive(Debug, Clone)]
pub struct ColumnTimestampExtractor {
    column_name: String,
    column_index: Option<usize>,
}

impl ColumnTimestampExtractor {
    pub fn new(column_name: String) -> Self {
        Self {
            column_name,
            column_index: None,
        }
    }
    
    fn get_column_index(&mut self, batch: &RecordBatch) -> Option<usize> {
        if let Some(idx) = self.column_index {
            return Some(idx);
        }
        
        let schema = batch.schema();
        for (i, field) in schema.fields().iter().enumerate() {
            if field.name() == &self.column_name {
                self.column_index = Some(i);
                return Some(i);
            }
        }
        None
    }
}

impl TimestampExtractor for ColumnTimestampExtractor {
    fn extract_timestamp(&self, batch: &RecordBatch, row: usize) -> Option<i64> {
        let column_index = self.column_index?;
        let column = batch.column(column_index);
        
        match column.data_type() {
            DataType::Timestamp(_, _) => {
                // Handle different timestamp types
                if let Some(array) = column.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                    array.is_valid(row).then(|| array.value(row) / 1000) // Convert to millis
                } else if let Some(array) = column.as_any().downcast_ref::<TimestampMillisecondArray>() {
                    array.is_valid(row).then(|| array.value(row))
                } else {
                    None
                }
            }
            DataType::Int64 => {
                let array = column.as_any().downcast_ref::<Int64Array>()?;
                array.is_valid(row).then(|| array.value(row))
            }
            _ => None,
        }
    }
    
    fn extract_timestamps(&self, batch: &RecordBatch) -> Vec<Option<i64>> {
        let mut result = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            result.push(self.extract_timestamp(batch, row));
        }
        result
    }
}

/// Watermark generation strategy
#[derive(Clone)]
pub enum WatermarkStrategy {
    /// Fixed delay behind maximum observed timestamp
    BoundedOutOfOrderness { 
        max_delay: Duration 
    },
    
    /// Monotonically increasing timestamps (no late data)
    AscendingTimestamps,
    
    /// Periodic watermark generation
    Periodic { 
        interval: Duration,
    },
    
    /// Custom watermark generator
    Custom(Arc<dyn WatermarkGenerator>),
    
    /// No watermarks generated
    NoWatermarks,
}

impl std::fmt::Debug for WatermarkStrategy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BoundedOutOfOrderness { max_delay } => {
                f.debug_struct("BoundedOutOfOrderness")
                    .field("max_delay", max_delay)
                    .finish()
            }
            Self::AscendingTimestamps => write!(f, "AscendingTimestamps"),
            Self::Periodic { interval } => {
                f.debug_struct("Periodic")
                    .field("interval", interval)
                    .finish()
            }
            Self::Custom(_) => write!(f, "Custom(...)"),
            Self::NoWatermarks => write!(f, "NoWatermarks"),
        }
    }
}

/// Trait for watermark generation
pub trait WatermarkGenerator: Send + Sync {
    /// Called for each event to potentially update watermark
    fn on_event(&mut self, timestamp: i64, current_watermark: i64) -> Option<Watermark>;
    
    /// Called periodically to emit watermarks
    fn on_periodic_emit(&mut self, current_time: i64) -> Option<Watermark>;
    
    /// Clone the generator
    fn clone_box(&self) -> Box<dyn WatermarkGenerator>;
}

/// Bounded out-of-orderness watermark generator
#[derive(Debug, Clone)]
pub struct BoundedOutOfOrdernessGenerator {
    max_delay: Duration,
    max_timestamp: i64,
    last_emitted_watermark: i64,
}

impl BoundedOutOfOrdernessGenerator {
    pub fn new(max_delay: Duration) -> Self {
        Self {
            max_delay,
            max_timestamp: i64::MIN,
            last_emitted_watermark: i64::MIN,
        }
    }
}

impl WatermarkGenerator for BoundedOutOfOrdernessGenerator {
    fn on_event(&mut self, timestamp: i64, _current_watermark: i64) -> Option<Watermark> {
        // Update max timestamp
        self.max_timestamp = self.max_timestamp.max(timestamp);
        
        // Calculate potential watermark
        let potential_watermark = self.max_timestamp - self.max_delay.as_millis() as i64;
        
        // Only emit if it advances the watermark
        if potential_watermark > self.last_emitted_watermark {
            self.last_emitted_watermark = potential_watermark;
            Some(Watermark::EventTime(potential_watermark))
        } else {
            None
        }
    }
    
    fn on_periodic_emit(&mut self, _current_time: i64) -> Option<Watermark> {
        // For bounded out-of-orderness, we emit on events, not periodically
        None
    }
    
    fn clone_box(&self) -> Box<dyn WatermarkGenerator> {
        Box::new(self.clone())
    }
}

/// Ascending timestamps watermark generator (assumes no late data)
#[derive(Debug, Clone)]
pub struct AscendingTimestampsGenerator {
    current_watermark: i64,
}

impl AscendingTimestampsGenerator {
    pub fn new() -> Self {
        Self {
            current_watermark: i64::MIN,
        }
    }
}

impl Default for AscendingTimestampsGenerator {
    fn default() -> Self {
        Self::new()
    }
}

impl WatermarkGenerator for AscendingTimestampsGenerator {
    fn on_event(&mut self, timestamp: i64, _current_watermark: i64) -> Option<Watermark> {
        // For ascending timestamps, watermark equals the timestamp
        if timestamp > self.current_watermark {
            self.current_watermark = timestamp;
            Some(Watermark::EventTime(timestamp))
        } else {
            None
        }
    }
    
    fn on_periodic_emit(&mut self, _current_time: i64) -> Option<Watermark> {
        None
    }
    
    fn clone_box(&self) -> Box<dyn WatermarkGenerator> {
        Box::new(self.clone())
    }
}

/// Periodic watermark generator
#[derive(Debug, Clone)]
pub struct PeriodicGenerator {
    interval: Duration,
    last_emit_time: Option<Instant>,
    max_timestamp: i64,
    last_emitted_watermark: i64,
    delay: Duration,
}

impl PeriodicGenerator {
    pub fn new(interval: Duration, delay: Duration) -> Self {
        Self {
            interval,
            last_emit_time: None,
            max_timestamp: i64::MIN,
            last_emitted_watermark: i64::MIN,
            delay,
        }
    }
}

impl WatermarkGenerator for PeriodicGenerator {
    fn on_event(&mut self, timestamp: i64, _current_watermark: i64) -> Option<Watermark> {
        // Update max timestamp but don't emit
        self.max_timestamp = self.max_timestamp.max(timestamp);
        None
    }
    
    fn on_periodic_emit(&mut self, _current_time: i64) -> Option<Watermark> {
        let now = Instant::now();
        
        // Check if it's time to emit
        let should_emit = match self.last_emit_time {
            Some(last) => now.duration_since(last) >= self.interval,
            None => true,
        };
        
        if should_emit {
            self.last_emit_time = Some(now);
            
            // Calculate watermark with delay
            let watermark = self.max_timestamp - self.delay.as_millis() as i64;
            
            if watermark > self.last_emitted_watermark {
                self.last_emitted_watermark = watermark;
                return Some(Watermark::EventTime(watermark));
            }
        }
        
        None
    }
    
    fn clone_box(&self) -> Box<dyn WatermarkGenerator> {
        Box::new(self.clone())
    }
}

/// Factory for creating watermark generators  
pub struct WatermarkGeneratorFactory;

impl WatermarkGeneratorFactory {
    pub fn create(strategy: &WatermarkStrategy) -> Option<Box<dyn WatermarkGenerator>> {
        match strategy {
            WatermarkStrategy::BoundedOutOfOrderness { max_delay } => {
                Some(Box::new(BoundedOutOfOrdernessGenerator::new(*max_delay)))
            }
            WatermarkStrategy::AscendingTimestamps => {
                Some(Box::new(AscendingTimestampsGenerator::new()))
            }
            WatermarkStrategy::Periodic { interval } => {
                Some(Box::new(PeriodicGenerator::new(
                    *interval,
                    Duration::from_secs(5), // Default delay
                )))
            }
            WatermarkStrategy::Custom(generator) => {
                Some(generator.clone_box())
            }
            WatermarkStrategy::NoWatermarks => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_bounded_out_of_orderness() {
        let mut gen = BoundedOutOfOrdernessGenerator::new(Duration::from_millis(1000));
        
        // First event
        let wm1 = gen.on_event(5000, 0);
        assert_eq!(wm1, Some(Watermark::EventTime(4000))); // 5000 - 1000
        
        // Event that doesn't advance watermark
        let wm2 = gen.on_event(4500, 4000);
        assert_eq!(wm2, None); // Max is still 5000
        
        // Event that advances watermark
        let wm3 = gen.on_event(7000, 4000);
        assert_eq!(wm3, Some(Watermark::EventTime(6000))); // 7000 - 1000
    }
    
    #[test]
    fn test_ascending_timestamps() {
        let mut gen = AscendingTimestampsGenerator::new();
        
        // Ascending events
        assert_eq!(gen.on_event(1000, 0), Some(Watermark::EventTime(1000)));
        assert_eq!(gen.on_event(2000, 1000), Some(Watermark::EventTime(2000)));
        assert_eq!(gen.on_event(3000, 2000), Some(Watermark::EventTime(3000)));
        
        // Out of order event (should not emit)
        assert_eq!(gen.on_event(2500, 3000), None);
    }
    
    #[test]
    fn test_periodic_generator() {
        let mut gen = PeriodicGenerator::new(
            Duration::from_millis(100),
            Duration::from_millis(500),
        );
        
        // Events update max timestamp but don't emit
        assert_eq!(gen.on_event(1000, 0), None);
        assert_eq!(gen.on_event(2000, 0), None);
        assert_eq!(gen.on_event(3000, 0), None);
        
        // Periodic emit
        let wm = gen.on_periodic_emit(3000);
        assert_eq!(wm, Some(Watermark::EventTime(2500))); // 3000 - 500
        
        // Next periodic emit (if enough time passed)
        gen.on_event(4000, 2500);
        let _wm2 = gen.on_periodic_emit(4000);
        // This might be None if not enough time has passed
    }
}