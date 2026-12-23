// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Scalar UDF that promotes empty AnyValue structs to null.
//!
//! AnyValue is an Arrow struct with a `type` column (UInt8) and nullable value columns.
//! When the `type` field is `0` (`AttributeValueType::Empty`), the attribute has no real
//! value -- the struct is merely a placeholder. `IS NOT NULL` on the struct itself always
//! returns `true` because the struct is always valid, even when empty.
//!
//! This function inspects the `type` field of an AnyValue struct and, for rows where
//! `type == 0`, sets the output null buffer so those rows appear as null. Non-struct
//! inputs are passed through unchanged.
//!
//! This is used to wrap each argument of a `coalesce` expression so that
//! `IS NOT NULL` correctly skips empty-value attributes and falls through to the next
//! argument.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, StructArray, UInt8Array};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::kernels::cmp::neq;
use arrow::datatypes::{DataType, Field, FieldRef, UInt8Type};
use datafusion::common::exec_err;
use datafusion::error::Result;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::scalar::ScalarValue;
use otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType;

/// Scalar UDF implementation that promotes empty AnyValue structs to null.
///
/// If the input is a struct with a `type` field, rows where `type == 0` (Empty)
/// are treated as null. Non-struct inputs are passed through unchanged.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct AnyvalNullabilityFunc {
    signature: Signature,
}

/// Wraps an expression with the `anyval_nullability` call.
pub fn anyval_nullability(inner: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(
            AnyvalNullabilityFunc::default(),
        ))),
        vec![inner],
    ))
}

impl Default for AnyvalNullabilityFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl AnyvalNullabilityFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for AnyvalNullabilityFunc {
    fn name(&self) -> &str {
        "anyval_nullability"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        // // If the input is a struct, return that struct type (for AnyValue inputs).
        // // If not, return Utf8 (for non-attribute inputs like literals) so it can
        // // be cast to the expected AnyValue struct type by downstream coercion.
        // match &arg_types[0] {
        //     DataType::Struct(_) => Ok(arg_types[0].clone()),
        //     _ => Ok(DataType::Utf8),
        // }
        todo!("execp error, shouldnt get called");
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<Arc<Field>> {
        // // For struct inputs, return the same field.
        // // For non-struct inputs (literals), return Utf8 so it can be coerced
        // // to the AnyValue struct type later.
        // if matches!(args.arg_fields[0].data_type(), DataType::Struct(_)) {
        //     Ok(Arc::clone(&args.arg_fields[0]))
        // } else {
        //     Ok(Arc::new(Field::new("anyval_nullability", DataType::Utf8, true)))
        // }

        // TODO: bounds check
        Ok(Arc::clone(&args.arg_fields[0]))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let args = args.args;
        if args.is_empty() {
            return exec_err!("{} function requires 1 argument, found 0", self.name());
        }

        match &args[0] {
            ColumnarValue::Scalar(scalar) => resolve_anyval_nullability_scalar(scalar),
            ColumnarValue::Array(arr) => resolve_anyval_nullability_array(Arc::clone(arr)),
        }
    }
}

/// Promote empty AnyValue rows in a scalar to null.
fn resolve_anyval_nullability_scalar(scalar: &ScalarValue) -> Result<ColumnarValue> {
    let arr = scalar.to_array()?;
    let result = resolve_anyval_nullability_struct(&arr)?;
    let scalar = ScalarValue::try_from_array(&result, 0)?;
    Ok(ColumnarValue::Scalar(scalar))
}

/// Promote empty AnyValue rows in an array to null.
fn resolve_anyval_nullability_array(arr: ArrayRef) -> Result<ColumnarValue> {
    let result = resolve_anyval_nullability_struct(&arr)?;
    Ok(ColumnarValue::Array(result))
}

/// Resolve the nullability of an AnyValue struct array.
///
/// Returns a new StructArray with a modified validity buffer: rows where
/// `type == 0` (Empty) become null. Non-struct inputs are returned unchanged.
fn resolve_anyval_nullability_struct(arr: &ArrayRef) -> Result<ArrayRef> {
    if !matches!(arr.data_type(), DataType::Struct(_)) {
        return Ok(Arc::clone(arr));
    }

    let struct_arr = arr.as_any().downcast_ref::<StructArray>().unwrap();
    let num_rows = struct_arr.len();

    if num_rows == 0 {
        return Ok(Arc::clone(arr));
    }

    // Get the struct-level null buffer (None means all valid).
    let struct_nulls = struct_arr.nulls().cloned();
    let original_validity = struct_nulls
        .as_ref()
        .map(|n| n.inner().clone())
        .unwrap_or_else(|| BooleanBuffer::new_set(num_rows));

    // Find the "type" field in the struct.
    let type_col = match struct_arr.column_by_name("type") {
        Some(col) => col,
        None => return Ok(Arc::clone(arr)),
    };

    // Compare type column with 0: type != 0 produces a BooleanArray.
    let type_ne_zero = neq(
        type_col,
        &UInt8Array::new_scalar(AttributeValueType::Empty as u8),
    )?;

    // Extract the type-validity BooleanBuffer from the BooleanArray.
    let bool_arr = type_ne_zero
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    let type_validity = get_validity_buffer(bool_arr, num_rows);

    // Combined validity: both struct and type != 0 must be true (AND).
    let combined_validity = &original_validity & &type_validity;

    let combined_nulls = if combined_validity.count_set_bits() == combined_validity.len() {
        // All valid -- no null buffer needed.
        None
    } else {
        Some(NullBuffer::new(combined_validity))
    };

    // Reconstruct with modified nulls.
    let (fields, columns, _) = struct_arr.clone().into_parts();
    Ok(Arc::new(StructArray::try_new(
        fields,
        columns,
        combined_nulls,
    )?))
}

/// Extract the validity BooleanBuffer from a BooleanArray.
///
/// For arrays with a null buffer, the null buffer is used (which is separate
/// from the values). For fully-valid arrays, the values buffer is used
/// directly (where true = valid, false = null).
fn get_validity_buffer(arr: &BooleanArray, num_rows: usize) -> BooleanBuffer {
    if let Some(nulls) = arr.nulls() {
        // Array has explicit nulls: use the null buffer directly
        nulls.inner().clone()
    } else {
        // Array is fully valid: the values buffer IS the validity
        // (true = valid, false = null/empty type)
        arr.values().clone()
    }
}

#[cfg(test)]
mod test {
    use super::*;

    use arrow::array::{ArrayRef, Int32Array};
    use arrow::buffer::NullBuffer;
    use arrow::datatypes::{DataType, Field, Fields, Int32Type};
    use datafusion::common::config::ConfigOptions;
    use datafusion::logical_expr::ScalarFunctionArgs;
    use std::sync::Arc;

    /// Invoke the UDF on an array and return the resulting array.
    fn invoke_array(
        arr: ArrayRef,
        num_rows: usize,
    ) -> Result<ArrayRef, datafusion::common::DataFusionError> {
        let func = AnyvalNullabilityFunc::new();
        let dt = arr.data_type().clone();
        let result = func.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(arr)],
            arg_fields: vec![Arc::new(Field::new("input", dt.clone(), true))],
            number_rows: num_rows,
            return_field: Arc::new(Field::new("output", dt, true)),
            config_options: Arc::new(ConfigOptions::default()),
        });
        match result? {
            ColumnarValue::Array(arr) => Ok(arr),
            other => Err(datafusion::common::DataFusionError::Execution(format!(
                "expected array result, got {:?}",
                other
            ))),
        }
    }

    /// Creates a StructArray with the given fields, column values, and validity.
    fn make_struct(
        fields: Fields,
        columns: Vec<ArrayRef>,
        validity: Option<NullBuffer>,
    ) -> StructArray {
        StructArray::try_new(fields, columns, validity).unwrap()
    }

    // Scenario: AnyValue struct with type=Empty (0) is nullified
    /// Guarantees: Rows with type=0 get null validity in the output
    #[test]
    fn test_promotes_empty_type_to_null() {
        let type_col = UInt8Array::from(vec![0u8, 1u8, 0u8, 1u8]);
        let str_col =
            Arc::new(Int32Array::from(vec![None, Some(100), None, Some(200)])) as ArrayRef;
        let fields = Fields::from(vec![
            Field::new("type", DataType::UInt8, false),
            Field::new("str", DataType::Int32, true),
        ]);
        let columns: Vec<ArrayRef> = vec![Arc::new(type_col), str_col];

        // All valid struct entries (no nulls at struct level).
        let struct_arr = make_struct(
            fields,
            columns,
            Some(NullBuffer::from(vec![true, true, true, true])),
        );

        let result = invoke_array(Arc::new(struct_arr.clone()), 4).unwrap();

        let result_struct = result.as_struct();
        // Row 0 and 2 have type=0, should be null.
        // Row 1 and 3 have type!=0, should be valid.
        assert!(result_struct.is_null(0), "row 0 should be null (type=0)");
        assert!(!result_struct.is_null(1), "row 1 should be valid (type!=0)");
        assert!(result_struct.is_null(2), "row 2 should be null (type=0)");
        assert!(!result_struct.is_null(3), "row 3 should be valid (type!=0)");
    }

    // Scenario: AnyValue struct with mixed struct-level nulls and empty type
    /// Guarantees: Result is null when either struct is null OR type=0
    #[test]
    fn test_combines_struct_validity_with_type_check() {
        let type_col = UInt8Array::from(vec![0u8, 1u8, 1u8]);
        let fields = vec![Field::new("type", DataType::UInt8, false)];
        let columns: Vec<ArrayRef> = vec![Arc::new(type_col)];

        // Row 1 has struct-level null, row 0 has type=0.
        let struct_arr = make_struct(
            Fields::from(vec![Field::new("type", DataType::UInt8, false)]),
            columns,
            Some(NullBuffer::from(vec![true, false, true])),
        );

        let result = invoke_array(Arc::new(struct_arr.clone()), 3).unwrap();
        let result_struct = result.as_struct();

        // Row 0: struct valid, type=0 -> null
        assert!(result_struct.is_null(0), "row 0 should be null (type=0)");
        // Row 1: struct null -> null
        assert!(
            result_struct.is_null(1),
            "row 1 should be null (struct null)"
        );
        // Row 2: struct valid, type!=0 -> valid
        assert!(!result_struct.is_null(2), "row 2 should be valid");
    }

    // Scenario: Non-struct input is passed through unchanged
    /// Guarantees: Non-struct arrays are returned as-is
    #[test]
    fn test_passthrough_non_struct() {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let result = invoke_array(Arc::clone(&input), 3).unwrap();
        assert_eq!(result.data_type(), &DataType::Int32);
        let result_int = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(result_int.value(0), 1);
        assert_eq!(result_int.value(1), 2);
        assert_eq!(result_int.value(2), 3);
    }

    // Scenario: AnyValue struct without a "type" field is passed through
    /// Guarantees: Structs missing the type field are returned unchanged
    #[test]
    fn test_passthrough_struct_without_type_field() {
        let col = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
        let fields = Fields::from(vec![Field::new("foo", DataType::Int32, true)]);
        let struct_arr = make_struct(fields, vec![col], None);

        let result = invoke_array(Arc::new(struct_arr.clone()), 3).unwrap();
        assert_eq!(result.data_type(), struct_arr.data_type());
    }

    // Scenario: Empty struct array
    /// Guarantees: Empty arrays are returned unchanged
    #[test]
    fn test_empty_struct_array() {
        let type_col = UInt8Array::from(Vec::<u8>::new());
        let fields = Fields::from(vec![Field::new("type", DataType::UInt8, false)]);
        let columns: Vec<ArrayRef> = vec![Arc::new(type_col)];
        let struct_arr = make_struct(fields, columns, Some(NullBuffer::from(&[] as &[bool])));

        let result = invoke_array(Arc::new(struct_arr.clone()), 0).unwrap();
        assert_eq!(result.len(), 0);
    }

    // Scenario: Scalar with type=Empty is nullified
    /// Guarantees: Scalar result is null when type=0
    #[test]
    fn test_scalar_promotes_empty_to_null() {
        let type_col = UInt8Array::from(vec![0u8]);
        let fields = Fields::from(vec![Field::new("type", DataType::UInt8, false)]);
        let columns: Vec<ArrayRef> = vec![Arc::new(type_col)];
        let struct_arr = make_struct(fields.clone(), columns, Some(NullBuffer::from(vec![true])));
        let arr: ArrayRef = Arc::new(struct_arr);
        let scalar = ScalarValue::try_from_array(&arr, 0).unwrap();

        let func = AnyvalNullabilityFunc::new();
        let result = func
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Scalar(scalar)],
                arg_fields: vec![Arc::new(Field::new(
                    "input",
                    DataType::Struct(fields.iter().map(Arc::clone).collect()),
                    true,
                ))],
                number_rows: 1,
                return_field: Arc::new(Field::new("output", DataType::Null, true)),
                config_options: Arc::new(ConfigOptions::default()),
            })
            .unwrap();

        match result {
            ColumnarValue::Scalar(sv) => {
                assert!(sv.is_null(), "scalar should be null");
            }
            other => panic!("expected scalar result, got {:?}", other),
        }
    }

    // Scenario: Scalar with type!=0 passes through
    /// Guarantees: Scalar result is non-null when type!=0
    #[test]
    fn test_scalar_preserves_non_empty() {
        let type_col = UInt8Array::from(vec![1u8]);
        let fields = Fields::from(vec![Field::new("type", DataType::UInt8, false)]);
        let columns: Vec<ArrayRef> = vec![Arc::new(type_col)];
        let struct_arr = make_struct(fields.clone(), columns, Some(NullBuffer::from(vec![true])));
        let arr: ArrayRef = Arc::new(struct_arr);
        let scalar = ScalarValue::try_from_array(&arr, 0).unwrap();

        let func = AnyvalNullabilityFunc::new();
        let result = func
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Scalar(scalar)],
                arg_fields: vec![Arc::new(Field::new(
                    "input",
                    DataType::Struct(fields.iter().map(Arc::clone).collect()),
                    true,
                ))],
                number_rows: 1,
                return_field: Arc::new(Field::new("output", DataType::Null, true)),
                config_options: Arc::new(ConfigOptions::default()),
            })
            .unwrap();

        match result {
            ColumnarValue::Scalar(sv) => {
                assert!(!sv.is_null(), "scalar should not be null");
            }
            other => panic!("expected scalar result, got {:?}", other),
        }
    }
}
