// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Scalar UDF that casts an AnyValue struct to a concrete Arrow data type.
//!
//! AnyValue is an Arrow `StructArray` with a `"type"` field (UInt8) that
//! acts as a runtime discriminator for which variant column holds the actual
//! value. This UDF dispatches per-row based on that `type` tag, extracts the
//! appropriate variant column, and casts it to the target type.
//!
//! If the input is **not** an AnyValue struct, the UDF delegates to
//! Arrow's built-in `cast` kernel so that regular scalar expressions also
//! work (e.g. casting `time_unix_nano` to Integer).

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StructArray, UInt8Array};
use arrow::buffer::NullBuffer;
use arrow::compute::cast as arrow_cast;
use arrow::compute::cast_with_options;
use arrow::datatypes::{DataType, Field};
use arrow::compute::CastOptions;
use datafusion::common::exec_err;
use datafusion::error::DataFusionError;
use datafusion::error::Result;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;
use otel_arrow_dfe_pdata::schema::consts;

use crate::pipeline::project::anyval::is_any_value_data_type;

/// Scalar UDF implementation that casts an AnyValue struct to a concrete
/// Arrow data type by dispatching per-row based on the `"type"` field.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct AnyValCastFunc {
    target_type: DataType,
    signature: Signature,
}

/// Wraps an expression with the `anyval_cast` call.
///
/// If the input is an AnyValue struct, the UDF dispatches per-row based on
/// the `"type"` field to extract the right variant, then casts it to
/// `target_type`.  For non-AnyValue inputs it delegates to Arrow's `cast`.
pub fn anyval_cast(inner: Expr, target_type: DataType) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(AnyValCastFunc::new(target_type)))),
        vec![inner],
    ))
}

impl AnyValCastFunc {
    pub fn new(target_type: DataType) -> Self {
        Self {
            target_type,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for AnyValCastFunc {
    fn name(&self) -> &str {
        "anyval_cast"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.target_type.clone())
    }

    fn documentation(&self) -> Option<&Documentation> {
        None
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let args = args.args;
        if args.is_empty() {
            return exec_err!(
                "{} function requires 1 argument, found 0",
                self.name()
            );
        }

        let arg = &args[0];
        let arg_data_type = arg.data_type();

        // Fast path: not an AnyValue struct → delegate to Arrow's cast
        if !is_any_value_data_type(&arg_data_type) {
            return match arg {
                ColumnarValue::Array(arr) => {
                    let result = arrow_cast(arr, &self.target_type)
                        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                    Ok(ColumnarValue::Array(result))
                }
                ColumnarValue::Scalar(scalar) => {
                    let arr = scalar.to_array()?;
                    let result = arrow_cast(&arr, &self.target_type)
                        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                    let scalar = ScalarValue::try_from_array(&result, 0)?;
                    Ok(ColumnarValue::Scalar(scalar))
                }
            };
        }

        match arg {
            ColumnarValue::Array(arr) => {
                let result = cast_anyval_to_type(arr, &self.target_type)?;
                Ok(ColumnarValue::Array(result))
            }
            ColumnarValue::Scalar(scalar) => {
                let arr = scalar.to_array()?;
                let result = cast_anyval_to_type(&arr, &self.target_type)?;
                let scalar = ScalarValue::try_from_array(&result, 0)?;
                Ok(ColumnarValue::Scalar(scalar))
            }
        }
    }
}

/// Cast an input array to the target type, handling both AnyValue and non-AnyValue inputs.
fn cast_anyval_to_type(input: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    // Fast path: not an AnyValue struct → delegate to Arrow's cast
    if !is_any_value_data_type(input.data_type()) {
        return arrow_cast(input, target_type)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None));
    }

    // AnyValue struct path
    let struct_arr = input
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "anyval_cast expected a StructArray, got {:?}",
                input.data_type()
            ))
        })?;

    let num_rows = struct_arr.len();

    let type_col = struct_arr
        .column_by_name(consts::ATTRIBUTE_TYPE)
        .ok_or_else(|| {
            DataFusionError::Execution(
                "anyval_cast: AnyValue struct is missing the 'type' field".into(),
            )
        })?;

    let type_arr = type_col
        .as_any()
        .downcast_ref::<UInt8Array>()
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "anyval_cast: 'type' field expected UInt8, got {:?}",
                type_col.data_type()
            ))
        })?;

    let struct_nulls = struct_arr.nulls().cloned();

    let variant_cols: Vec<Option<ArrayRef>> = [
        consts::ATTRIBUTE_STR,
        consts::ATTRIBUTE_INT,
        consts::ATTRIBUTE_DOUBLE,
        consts::ATTRIBUTE_BOOL,
        consts::ATTRIBUTE_BYTES,
    ]
    .iter()
    .map(|name| struct_arr.column_by_name(*name).cloned())
    .collect();

    dispatch_cast_anyval_to_type(struct_arr, type_arr, &variant_cols, &struct_nulls, num_rows, target_type)
}

// TODO: the way this is implement sucks and was vibe-coded with no feedback to
// the machine. It needs an optimization round

/// Map a raw type byte to the variant column index in the struct.
/// Returns `None` for types that produce null (Empty, Map, Slice).
fn variant_col_index(t: u8) -> Option<usize> {
    match t {
        1 => Some(0),  // Str
        2 => Some(1),  // Int
        3 => Some(2),  // Double
        4 => Some(3),  // Bool
        7 => Some(4),  // Bytes
        _ => None,     // Empty(0), Map(5), Slice(6)
    }
}

/// Core dispatch: cast each variant column to the target type, then use a
/// take kernel with per-row indices to select the right variant value.
fn dispatch_cast_anyval_to_type(
    struct_arr: &StructArray,
    type_arr: &UInt8Array,
    variant_cols: &[Option<ArrayRef>],
    struct_nulls: &Option<NullBuffer>,
    num_rows: usize,
    target_type: &DataType,
) -> Result<ArrayRef> {
    // First, determine which variant columns are actually used by at least one
    // row in this batch. A variant at index `vi` is used if any row's type tag
    // maps to it.
    let mut variant_used = vec![false; variant_cols.len()];
    for i in 0..num_rows {
        if type_arr.is_null(i) {
            continue;
        }
        if let Some(vi) = variant_col_index(type_arr.value(i)) {
            variant_used[vi] = true;
        }
    }

    let options = CastOptions {
        safe: false, // return errors instead of nulls for incompatible casts
        ..CastOptions::default()
    };

    // For each variant column, try to cast to the target type.
    // - If the variant is actually used by at least one row and cast fails → error
    // - If the variant is unused, silent failure is OK (no row will dispatch there)
    let mut variant_casted: Vec<Option<ArrayRef>> = Vec::with_capacity(variant_cols.len());
    for (i, col) in variant_cols.iter().enumerate() {
        variant_casted.push(match col {
            Some(arr) if !arr.is_empty() => {
                match cast_with_options(arr, target_type, &options) {
                    Ok(cast) => Some(cast),
                    Err(e) if variant_used[i] => {
                        // Variant is actually used by some rows → propagate the error
                        return Err(DataFusionError::ArrowError(
                            Box::new(e),
                            Some(format!(
                                "cannot cast anyval variant {i} (used by some rows) to {:?}",
                                target_type
                            )),
                        ));
                    }
                    Err(_) => None, // unused variant can't be cast → silently discard
                }
            }
            _ => None, // column is missing or empty
        });
    }

    // Collect only the successfully-cast variants and their original indices.
    let usable: Vec<(usize, &ArrayRef)> = variant_casted
        .iter()
        .enumerate()
        .filter_map(|(i, c)| c.as_ref().map(|arr| (i, arr)))
        .collect();

    if usable.is_empty() || usable.iter().all(|(_, arr)| arr.is_empty()) {
        let null_arr = make_null_array(target_type, num_rows);
        return Ok(null_arr);
    }

    // Build per-row indices into the concatenated usable-variant array.
    // Each usable variant occupies `num_rows` slots.
    // We map the original variant index → position in the usable list.
    let mut usable_idx_map = vec![None::<usize>; variant_cols.len()];
    for (pos, (&(orig_idx, _))) in usable.iter().enumerate() {
        usable_idx_map[orig_idx] = Some(pos);
    }

    let mut indices_data: Vec<i64> = Vec::with_capacity(num_rows);
    let mut valid_bits: Vec<bool> = Vec::with_capacity(num_rows);

    for i in 0..num_rows {
        let is_null = struct_nulls
            .as_ref()
            .map_or(false, |n| n.is_null(i))
            || type_arr.is_null(i);

        if is_null {
            indices_data.push(-1);
            valid_bits.push(false);
            continue;
        }

        match variant_col_index(type_arr.value(i)) {
            Some(vi) => {
                match usable_idx_map[vi] {
                    Some(usable_pos) => {
                        // This variant is usable: index into its block
                        indices_data.push((usable_pos * num_rows + i) as i64);
                        valid_bits.push(true);
                    }
                    None => {
                        // This variant couldn't be cast → result is null
                        indices_data.push(-1);
                        valid_bits.push(false);
                    }
                }
            }
            None => {
                // Empty/Map/Slice type → result is null
                indices_data.push(-1);
                valid_bits.push(false);
            }
        }
    }

    // Build a concatenated array from only the usable casted variants
    let concat_arr = arrow::compute::concat(
        &usable.iter().map(|&(_, arr)| &**arr as &dyn Array).collect::<Vec<_>>(),
    )
    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

    let validity = NullBuffer::from(valid_bits);
    let indices_arr = arrow::array::Int64Array::new(indices_data.into_iter().collect(), Some(validity));

    let result = arrow::compute::take(&concat_arr, &indices_arr, None)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

    Ok(result)
}

/// Create a null-filled array of the given data type with `length` elements.
fn make_null_array(dt: &DataType, length: usize) -> ArrayRef {
    match dt {
        DataType::Int64 => Arc::new(arrow::array::Int64Array::new_null(length)),
        DataType::Float64 => Arc::new(arrow::array::Float64Array::new_null(length)),
        DataType::Boolean => Arc::new(arrow::array::BooleanArray::new_null(length)),
        DataType::Utf8 => Arc::new(arrow::array::StringArray::new_null(length)),
        DataType::Binary => Arc::new(arrow::array::BinaryArray::new_null(length)),
        other => {
            // Generic fallback: create a NullArray
            use arrow::array::NullArray;
            Arc::new(NullArray::new(length)) as ArrayRef
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        BooleanArray, Float64Array, Int64Array, StringArray, UInt8Array,
    };
    use arrow::datatypes::Fields;

    /// Helper: build an AnyValue StructArray from per-variant arrays.
    fn make_anyval_struct(
        types: &[u8],
        str_vals: &[Option<&str>],
        int_vals: &[Option<i64>],
        double_vals: &[Option<f64>],
        bool_vals: &[Option<bool>],
        bytes_vals: &[Option<&[u8]>],
    ) -> ArrayRef {
        let fields = vec![
            Field::new(consts::ATTRIBUTE_TYPE, DataType::UInt8, false),
            Field::new(consts::ATTRIBUTE_STR, DataType::Utf8, true),
            Field::new(consts::ATTRIBUTE_INT, DataType::Int64, true),
            Field::new(consts::ATTRIBUTE_DOUBLE, DataType::Float64, true),
            Field::new(consts::ATTRIBUTE_BOOL, DataType::Boolean, true),
            Field::new(consts::ATTRIBUTE_BYTES, DataType::Binary, true),
        ];

        let columns: Vec<ArrayRef> = vec![
            Arc::new(UInt8Array::from(types.to_vec())) as ArrayRef,
            Arc::new(StringArray::from(str_vals.to_vec())) as ArrayRef,
            Arc::new(Int64Array::from(int_vals.to_vec())) as ArrayRef,
            Arc::new(Float64Array::from(double_vals.to_vec())) as ArrayRef,
            Arc::new(BooleanArray::from(bool_vals.to_vec())) as ArrayRef,
            Arc::new(arrow::array::BinaryArray::from(bytes_vals.to_vec())) as ArrayRef,
        ];

        Arc::new(StructArray::new(Fields::from(fields), columns, None))
    }

    /// Scenario: cast AnyValue with bool values to Integer
    /// Guarantees: true → 1, false → 0
    #[test]
    fn test_cast_bool_to_int() {
        let input = make_anyval_struct(
            &[4, 4, 4],
            &[None, None, None],
            &[None, None, None],
            &[None, None, None],
            &[Some(true), Some(false), Some(true)],
            &[None, None, None],
        );

        let result = cast_anyval_to_type(&input, &DataType::Int64).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(arr.value(0), 1);
        assert_eq!(arr.value(1), 0);
        assert_eq!(arr.value(2), 1);
        assert!(!arr.is_null(0));
        assert!(!arr.is_null(1));
        assert!(!arr.is_null(2));
    }

    /// Scenario: cast AnyValue with int values to Double
    /// Guarantees: integer values are correctly converted to doubles
    #[test]
    fn test_cast_int_to_double() {
        let input = make_anyval_struct(
            &[2, 2],
            &[None, None],
            &[Some(42), Some(-7)],
            &[None, None],
            &[None, None],
            &[None, None],
        );

        let result = cast_anyval_to_type(&input, &DataType::Float64).unwrap();
        let arr = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(arr.value(0), 42.0);
        assert_eq!(arr.value(1), -7.0);
    }

    /// Scenario: cast AnyValue with double values to Integer
    /// Guarantees: fractional part is truncated toward zero
    #[test]
    fn test_cast_double_to_int() {
        let input = make_anyval_struct(
            &[3],
            &[None],
            &[None],
            &[Some(3.7)],
            &[None],
            &[None],
        );

        let result = cast_anyval_to_type(&input, &DataType::Int64).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(arr.value(0), 3);
    }

    /// Scenario: cast AnyValue with Empty type → result should be null
    /// Guarantees: Empty type tags produce null in the output
    #[test]
    fn test_cast_empty_type_is_null() {
        let input = make_anyval_struct(
            &[0, 2, 0],
            &[None, None, None],
            &[None, Some(99), None],
            &[None, None, None],
            &[None, None, None],
            &[None, None, None],
        );

        let result = cast_anyval_to_type(&input, &DataType::Int64).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(arr.is_null(0));
        assert!(!arr.is_null(1));
        assert_eq!(arr.value(1), 99);
        assert!(arr.is_null(2));
    }

    /// Scenario: cast AnyValue with string values to String (pass-through)
    /// Guarantees: string values are preserved as-is
    #[test]
    fn test_cast_str_to_str() {
        let input = make_anyval_struct(
            &[1, 1],
            &[Some("hello"), Some("world")],
            &[None, None],
            &[None, None],
            &[None, None],
            &[None, None],
        );

        let result = cast_anyval_to_type(&input, &DataType::Utf8).unwrap();
        let arr = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(arr.value(0), "hello");
        assert_eq!(arr.value(1), "world");
    }

    /// Scenario: cast AnyValue with bool values to Boolean
    /// Guarantees: bool values are preserved as-is
    #[test]
    fn test_cast_bool_to_bool() {
        let input = make_anyval_struct(
            &[4, 4],
            &[None, None],
            &[None, None],
            &[None, None],
            &[Some(true), Some(false)],
            &[None, None],
        );

        let result = cast_anyval_to_type(&input, &DataType::Boolean).unwrap();
        let arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(arr.value(0));
        assert!(!arr.value(1));
    }

    /// Scenario: cast AnyValue with bool values to Double
    /// Guarantees: true → 1.0, false → 0.0
    #[test]
    fn test_cast_bool_to_double() {
        let input = make_anyval_struct(
            &[4, 4],
            &[None, None],
            &[None, None],
            &[None, None],
            &[Some(true), Some(false)],
            &[None, None],
        );

        let result = cast_anyval_to_type(&input, &DataType::Float64).unwrap();
        let arr = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(arr.value(0), 1.0);
        assert_eq!(arr.value(1), 0.0);
    }

    /// Scenario: mixed type values in a single batch (all castable to Int64)
    /// Guarantees: each row is dispatched to the correct variant column and cast
    #[test]
    fn test_cast_mixed_types_to_int() {
        // Int=10, Double=2.5→2, Bool=true→1
        let input = make_anyval_struct(
            &[2, 3, 4],
            &[None, None, None],
            &[Some(10), None, None],
            &[None, Some(2.5), None],
            &[None, None, Some(true)],
            &[None, None, None],
        );

        let result = cast_anyval_to_type(&input, &DataType::Int64).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(arr.value(0), 10);
        assert!(!arr.is_null(0));
        assert_eq!(arr.value(1), 2); // 2.5 truncated
        assert_eq!(arr.value(2), 1); // true → 1
    }

    /// Scenario: non-AnyValue input → delegates to Arrow cast
    /// Guarantees: plain Int64 array is cast to Float64 correctly
    #[test]
    fn test_non_anyval_passthrough() {
        let input: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let result = cast_anyval_to_type(&input, &DataType::Float64).unwrap();
        let arr = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(arr.value(0), 1.0);
        assert_eq!(arr.value(1), 2.0);
        assert_eq!(arr.value(2), 3.0);
    }

    /// Scenario: variant column with null values
    /// Guarantees: null in variant column → null in result
    #[test]
    fn test_variant_null_propagates() {
        let input = make_anyval_struct(
            &[2, 2],
            &[None, None],
            &[Some(42), None],
            &[None, None],
            &[None, None],
            &[None, None],
        );

        let result = cast_anyval_to_type(&input, &DataType::Int64).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(!arr.is_null(0));
        assert_eq!(arr.value(0), 42);
        assert!(arr.is_null(1));
    }
}
