use std::sync::Arc;

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;

use super::Watermark;

/// Extract watermark from RecordBatch metadata
pub fn extract_watermark(batch: &RecordBatch) -> Option<Watermark> {
    batch.schema()
        .metadata()
        .get("watermark")
        .and_then(|w| {
            if w == "MAX" {
                Some(Watermark::MaxWatermark)
            } else {
                w.parse::<i64>().ok().map(Watermark::EventTime)
            }
        })
}

/// Attach watermark to RecordBatch metadata
pub fn attach_watermark(batch: RecordBatch, watermark: Watermark) -> RecordBatch {
    let mut metadata = batch.schema().metadata().clone();
    
    match watermark {
        Watermark::EventTime(ts) => {
            metadata.insert("watermark".to_string(), ts.to_string());
        }
        Watermark::MaxWatermark => {
            metadata.insert("watermark".to_string(), "MAX".to_string());
        }
    }
    
    // Create new schema with updated metadata
    let fields = batch.schema().fields().to_vec();
    let schema = Arc::new(Schema::new_with_metadata(fields, metadata));
    
    // Create new batch with updated schema
    RecordBatch::try_new(schema, batch.columns().to_vec())
        .expect("Failed to create batch with watermark")
}

/// Remove watermark from RecordBatch metadata
pub fn remove_watermark(batch: RecordBatch) -> RecordBatch {
    let mut metadata = batch.schema().metadata().clone();
    metadata.remove("watermark");
    
    // Create new schema without watermark metadata
    let fields = batch.schema().fields().to_vec();
    let schema = Arc::new(Schema::new_with_metadata(fields, metadata));
    
    // Create new batch with updated schema
    RecordBatch::try_new(schema, batch.columns().to_vec())
        .expect("Failed to create batch without watermark")
}

/// Check if a batch has a watermark
pub fn has_watermark(batch: &RecordBatch) -> bool {
    batch.schema().metadata().contains_key("watermark")
}

/// Strategy for aligning watermarks from multiple inputs
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlignmentStrategy {
    /// Use minimum watermark from all inputs (most conservative)
    MinWatermark,
    /// Use maximum watermark from all inputs (most aggressive)
    MaxWatermark,
    /// Wait for all inputs to have watermarks before emitting
    WaitForAll,
    /// Use a specific input's watermark
    UseInput(usize),
}

/// Aligns watermarks from multiple input streams
#[derive(Debug, Clone)]
pub struct WatermarkAligner {
    input_watermarks: Vec<Option<Watermark>>,
    alignment_strategy: AlignmentStrategy,
    last_output_watermark: Option<Watermark>,
}

impl WatermarkAligner {
    /// Create a new watermark aligner for the given number of inputs
    pub fn new(num_inputs: usize, strategy: AlignmentStrategy) -> Self {
        Self {
            input_watermarks: vec![None; num_inputs],
            alignment_strategy: strategy,
            last_output_watermark: None,
        }
    }
    
    /// Update watermark for a specific input
    pub fn update_input(&mut self, input_idx: usize, watermark: Option<Watermark>) {
        if input_idx < self.input_watermarks.len() {
            self.input_watermarks[input_idx] = watermark;
        }
    }
    
    /// Update watermark from a batch for a specific input
    pub fn update_from_batch(&mut self, input_idx: usize, batch: &RecordBatch) {
        let watermark = extract_watermark(batch);
        self.update_input(input_idx, watermark);
    }
    
    /// Compute the output watermark based on alignment strategy
    pub fn compute_output_watermark(&mut self) -> Option<Watermark> {
        let new_watermark = match self.alignment_strategy {
            AlignmentStrategy::MinWatermark => {
                // Use minimum of all available watermarks
                self.input_watermarks
                    .iter()
                    .filter_map(|&w| w)
                    .min()
            }
            AlignmentStrategy::MaxWatermark => {
                // Use maximum of all available watermarks
                self.input_watermarks
                    .iter()
                    .filter_map(|&w| w)
                    .max()
            }
            AlignmentStrategy::WaitForAll => {
                // Only emit if all inputs have watermarks
                if self.input_watermarks.iter().all(|w| w.is_some()) {
                    self.input_watermarks
                        .iter()
                        .filter_map(|&w| w)
                        .min()
                } else {
                    None
                }
            }
            AlignmentStrategy::UseInput(idx) => {
                // Use watermark from specific input
                if idx < self.input_watermarks.len() {
                    self.input_watermarks[idx]
                } else {
                    None
                }
            }
        };
        
        // Only emit if watermark advances
        if let Some(new_wm) = new_watermark {
            if self.last_output_watermark.map_or(true, |last| new_wm > last) {
                self.last_output_watermark = Some(new_wm);
                Some(new_wm)
            } else {
                None
            }
        } else {
            None
        }
    }
    
    /// Get the current watermarks for all inputs
    pub fn input_watermarks(&self) -> &[Option<Watermark>] {
        &self.input_watermarks
    }
    
    /// Get the last output watermark
    pub fn last_output_watermark(&self) -> Option<Watermark> {
        self.last_output_watermark
    }
    
    /// Reset all watermarks
    pub fn reset(&mut self) {
        self.input_watermarks.fill(None);
        self.last_output_watermark = None;
    }
}

/// Utility for propagating watermarks through a chain of operators
pub struct WatermarkPropagator {
    /// Whether to propagate watermarks
    enabled: bool,
    /// Current watermark
    current_watermark: Option<Watermark>,
}

impl WatermarkPropagator {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            current_watermark: None,
        }
    }
    
    /// Process a batch, extracting and storing its watermark
    pub fn process_batch(&mut self, batch: &RecordBatch) {
        if self.enabled {
            if let Some(wm) = extract_watermark(batch) {
                self.current_watermark = Some(wm);
            }
        }
    }
    
    /// Apply the current watermark to a batch
    pub fn apply_watermark(&self, batch: RecordBatch) -> RecordBatch {
        if self.enabled {
            if let Some(wm) = self.current_watermark {
                attach_watermark(batch, wm)
            } else {
                batch
            }
        } else {
            batch
        }
    }
    
    /// Get the current watermark
    pub fn current_watermark(&self) -> Option<Watermark> {
        self.current_watermark
    }
    
    /// Update the current watermark
    pub fn update_watermark(&mut self, watermark: Watermark) {
        if self.enabled {
            self.current_watermark = Some(watermark);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow::datatypes::Field;
    
    fn create_test_batch() -> RecordBatch {
        let array = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let schema = Arc::new(Schema::new(vec![
            Field::new("col", arrow::datatypes::DataType::Int32, false),
        ]));
        RecordBatch::try_new(schema, vec![array]).unwrap()
    }
    
    #[test]
    fn test_watermark_attachment_extraction() {
        let batch = create_test_batch();
        
        // Initially no watermark
        assert_eq!(extract_watermark(&batch), None);
        assert!(!has_watermark(&batch));
        
        // Attach watermark
        let watermark = Watermark::EventTime(1000);
        let batch_with_wm = attach_watermark(batch.clone(), watermark);
        
        // Extract watermark
        assert_eq!(extract_watermark(&batch_with_wm), Some(watermark));
        assert!(has_watermark(&batch_with_wm));
        
        // Test max watermark
        let max_wm = Watermark::MaxWatermark;
        let batch_with_max = attach_watermark(batch.clone(), max_wm);
        assert_eq!(extract_watermark(&batch_with_max), Some(max_wm));
        
        // Remove watermark
        let batch_without = remove_watermark(batch_with_wm);
        assert_eq!(extract_watermark(&batch_without), None);
        assert!(!has_watermark(&batch_without));
    }
    
    #[test]
    fn test_watermark_aligner_min_strategy() {
        let mut aligner = WatermarkAligner::new(3, AlignmentStrategy::MinWatermark);
        
        // Update inputs
        aligner.update_input(0, Some(Watermark::EventTime(1000)));
        aligner.update_input(1, Some(Watermark::EventTime(2000)));
        aligner.update_input(2, Some(Watermark::EventTime(1500)));
        
        // Should return minimum
        assert_eq!(
            aligner.compute_output_watermark(),
            Some(Watermark::EventTime(1000))
        );
        
        // Update minimum input
        aligner.update_input(0, Some(Watermark::EventTime(1800)));
        assert_eq!(
            aligner.compute_output_watermark(),
            Some(Watermark::EventTime(1500))
        );
    }
    
    #[test]
    fn test_watermark_aligner_wait_for_all() {
        let mut aligner = WatermarkAligner::new(3, AlignmentStrategy::WaitForAll);
        
        // Update only some inputs
        aligner.update_input(0, Some(Watermark::EventTime(1000)));
        aligner.update_input(1, Some(Watermark::EventTime(2000)));
        
        // Should return None (not all inputs have watermarks)
        assert_eq!(aligner.compute_output_watermark(), None);
        
        // Update last input
        aligner.update_input(2, Some(Watermark::EventTime(1500)));
        
        // Now should return minimum
        assert_eq!(
            aligner.compute_output_watermark(),
            Some(Watermark::EventTime(1000))
        );
    }
    
    #[test]
    fn test_watermark_propagator() {
        let mut propagator = WatermarkPropagator::new(true);
        let batch = create_test_batch();
        
        // Initially no watermark
        assert_eq!(propagator.current_watermark(), None);
        
        // Process batch with watermark
        let watermark = Watermark::EventTime(1000);
        let batch_with_wm = attach_watermark(batch.clone(), watermark);
        propagator.process_batch(&batch_with_wm);
        
        assert_eq!(propagator.current_watermark(), Some(watermark));
        
        // Apply watermark to new batch
        let new_batch = create_test_batch();
        let propagated = propagator.apply_watermark(new_batch);
        assert_eq!(extract_watermark(&propagated), Some(watermark));
    }
}