//! User-Defined Function (UDF) support for DFX
//! 
//! This module provides helpers for creating and registering custom functions
//! including scalar UDFs, aggregate UDFs (UDAFs), and window UDFs (UDWFs).

use std::any::Any;
use std::sync::Arc;
use anyhow::Result;
use arrow::array::{Array, ArrayRef};
use arrow::datatypes::{DataType, Field};
use datafusion::common::cast::as_float64_array;
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility, WindowUDF, WindowUDFImpl,
    PartitionEvaluator,
};
use datafusion::logical_expr::function::{WindowUDFFieldArgs, PartitionEvaluatorArgs};
use datafusion::scalar::ScalarValue;

/// A simple scalar UDF implementation that wraps a closure
pub struct SimpleScalarUDF {
    name: String,
    signature: Signature,
    return_type: DataType,
    func: Arc<dyn Fn(&[ArrayRef]) -> Result<ArrayRef> + Send + Sync>,
}

impl SimpleScalarUDF {
    /// Create a new simple scalar UDF
    pub fn new(
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        volatility: Volatility,
        func: impl Fn(&[ArrayRef]) -> Result<ArrayRef> + Send + Sync + 'static,
    ) -> Self {
        let signature = Signature::exact(input_types, volatility);
        Self {
            name: name.into(),
            signature,
            return_type,
            func: Arc::new(func),
        }
    }

    /// Create a scalar UDF that accepts any number of arguments of the same type
    pub fn new_variadic(
        name: impl Into<String>,
        _arg_type: DataType,
        return_type: DataType,
        volatility: Volatility,
        func: impl Fn(&[ArrayRef]) -> Result<ArrayRef> + Send + Sync + 'static,
    ) -> Self {
        let signature = Signature::variadic_any(volatility);
        Self {
            name: name.into(),
            signature,
            return_type,
            func: Arc::new(func),
        }
    }
}

impl std::fmt::Debug for SimpleScalarUDF {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimpleScalarUDF")
            .field("name", &self.name)
            .field("signature", &self.signature)
            .field("return_type", &self.return_type)
            .finish()
    }
}

impl ScalarUDFImpl for SimpleScalarUDF {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(self.return_type.clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        // Extract the arrays from the arguments
        let arrays: Vec<ArrayRef> = args.args
            .iter()
            .map(|arg| match arg {
                ColumnarValue::Array(array) => Ok(array.clone()),
                ColumnarValue::Scalar(scalar) => {
                    scalar.to_array_of_size(args.number_rows)
                }
            })
            .collect::<DFResult<Vec<_>>>()?;

        // Call the user function
        let result = (self.func)(&arrays)
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;

        Ok(ColumnarValue::Array(result))
    }
}

/// A simple aggregate UDF implementation
pub struct SimpleAggregateUDF {
    name: String,
    signature: Signature,
    return_type: DataType,
    accumulator: Arc<dyn Fn() -> Box<dyn Accumulator> + Send + Sync>,
}

impl SimpleAggregateUDF {
    /// Create a new simple aggregate UDF
    pub fn new(
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        volatility: Volatility,
        accumulator: impl Fn() -> Box<dyn Accumulator> + Send + Sync + 'static,
    ) -> Self {
        let signature = Signature::exact(input_types, volatility);
        Self {
            name: name.into(),
            signature,
            return_type,
            accumulator: Arc::new(accumulator),
        }
    }
}

impl std::fmt::Debug for SimpleAggregateUDF {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimpleAggregateUDF")
            .field("name", &self.name)
            .field("signature", &self.signature)
            .field("return_type", &self.return_type)
            .finish()
    }
}

impl AggregateUDFImpl for SimpleAggregateUDF {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(self.return_type.clone())
    }

    fn accumulator(&self, _acc_args: datafusion::logical_expr::function::AccumulatorArgs) -> DFResult<Box<dyn Accumulator>> {
        Ok((self.accumulator)())
    }
}

/// A simple window UDF implementation
pub struct SimpleWindowUDF {
    name: String,
    signature: Signature,
    return_type: DataType,
    partition_evaluator: Arc<dyn Fn() -> Box<dyn PartitionEvaluator> + Send + Sync>,
}

impl SimpleWindowUDF {
    /// Create a new simple window UDF
    pub fn new(
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        volatility: Volatility,
        partition_evaluator: impl Fn() -> Box<dyn PartitionEvaluator> + Send + Sync + 'static,
    ) -> Self {
        let signature = Signature::exact(input_types, volatility);
        Self {
            name: name.into(),
            signature,
            return_type,
            partition_evaluator: Arc::new(partition_evaluator),
        }
    }
}

impl std::fmt::Debug for SimpleWindowUDF {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimpleWindowUDF")
            .field("name", &self.name)
            .field("signature", &self.signature)
            .field("return_type", &self.return_type)
            .finish()
    }
}

impl WindowUDFImpl for SimpleWindowUDF {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> DFResult<Arc<Field>> {
        Ok(Arc::new(Field::new(
            field_args.name(),
            self.return_type.clone(),
            true,
        )))
    }

    fn partition_evaluator(&self, _args: PartitionEvaluatorArgs) -> DFResult<Box<dyn PartitionEvaluator>> {
        Ok((self.partition_evaluator)())
    }
}

/// Example accumulator for sum aggregation
#[derive(Debug)]
pub struct SumAccumulator {
    sum: Option<f64>,
}

impl SumAccumulator {
    pub fn new() -> Self {
        Self { sum: None }
    }
}

impl Accumulator for SumAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        if values.is_empty() {
            return Ok(());
        }
        
        let array = as_float64_array(&values[0])?;
        for i in 0..array.len() {
            if !array.is_null(i) {
                let value = array.value(i);
                self.sum = Some(self.sum.unwrap_or(0.0) + value);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        Ok(ScalarValue::Float64(self.sum))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Float64(self.sum)])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        if states.is_empty() {
            return Ok(());
        }
        
        let array = as_float64_array(&states[0])?;
        for i in 0..array.len() {
            if !array.is_null(i) {
                let value = array.value(i);
                self.sum = Some(self.sum.unwrap_or(0.0) + value);
            }
        }
        Ok(())
    }
}

/// Builder functions for creating UDFs easily
pub mod builders {
    use super::*;

    /// Create a simple scalar UDF from a closure
    pub fn create_scalar_udf(
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        func: impl Fn(&[ArrayRef]) -> Result<ArrayRef> + Send + Sync + 'static,
    ) -> ScalarUDF {
        let udf_impl = SimpleScalarUDF::new(
            name,
            input_types,
            return_type,
            Volatility::Immutable,
            func,
        );
        ScalarUDF::new_from_impl(udf_impl)
    }

    /// Create a scalar UDF with custom volatility
    pub fn create_scalar_udf_with_volatility(
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        volatility: Volatility,
        func: impl Fn(&[ArrayRef]) -> Result<ArrayRef> + Send + Sync + 'static,
    ) -> ScalarUDF {
        let udf_impl = SimpleScalarUDF::new(
            name,
            input_types,
            return_type,
            volatility,
            func,
        );
        ScalarUDF::new_from_impl(udf_impl)
    }

    /// Create a simple aggregate UDF
    pub fn create_aggregate_udf(
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        accumulator: impl Fn() -> Box<dyn Accumulator> + Send + Sync + 'static,
    ) -> AggregateUDF {
        let udf_impl = SimpleAggregateUDF::new(
            name,
            input_types,
            return_type,
            Volatility::Immutable,
            accumulator,
        );
        AggregateUDF::new_from_impl(udf_impl)
    }

    /// Create a simple window UDF
    pub fn create_window_udf(
        name: impl Into<String>,
        input_types: Vec<DataType>,
        return_type: DataType,
        partition_evaluator: impl Fn() -> Box<dyn PartitionEvaluator> + Send + Sync + 'static,
    ) -> WindowUDF {
        let udf_impl = SimpleWindowUDF::new(
            name,
            input_types,
            return_type,
            Volatility::Immutable,
            partition_evaluator,
        );
        WindowUDF::new_from_impl(udf_impl)
    }
}