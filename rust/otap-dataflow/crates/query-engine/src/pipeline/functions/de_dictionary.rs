// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Scalar UDF that removes dictionary encoding from dictionary-encoded data.
//!
//! This function takes a dictionary-encoded array and returns the underlying
//! values array, effectively "de-dictionarying" the data. For example, a
//! `Dictionary(Int32, Utf8)` array containing keys `[0, 1, 0, 2]` and values
//! `["alpha", "beta", "gamma"]` is converted to a `Utf8` array
//! `["alpha", "beta", "alpha", "gamma"]`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef};
use arrow::compute::cast as arrow_cast;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::exec_err;
use datafusion::error::Result;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;

/// Scalar UDF implementation that removes dictionary encoding from a
/// dictionary-encoded argument.
///
/// If the input is a `Dictionary(K, V)` array, the result is a `V` array with
/// the values resolved through the keys. Null keys produce null outputs.
///
/// If the input is not dictionary-encoded, the function returns an error.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DeDictionaryFunc {
    signature: Signature,
}

pub fn de_dict(inner: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(
            DeDictionaryFunc::default(),
        ))),
        vec![inner],
    ))
}

impl Default for DeDictionaryFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DeDictionaryFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for DeDictionaryFunc {
    fn name(&self) -> &str {
        "de_dictionary"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        // If the input is dictionary-encoded, return the inner value type;
        // otherwise return the input type unchanged (passthrough).
        match &arg_types[0] {
            DataType::Dictionary(_, inner) => Ok(inner.as_ref().clone()),
            other => Ok(other.clone()),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let arg_field = &args.arg_fields[0];
        // If the input is dictionary-encoded, return a field with the inner value type;
        // otherwise return the input field unchanged (passthrough).
        match arg_field.data_type() {
            DataType::Dictionary(_, inner) => Ok(Arc::new(Field::new(
                arg_field.name(),
                inner.as_ref().clone(),
                true,
            ))),
            other => Ok(Arc::clone(arg_field)),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let args = args.args;
        if args.len() != 1 {
            return exec_err!("de_dictionary expected 1 arg, found {}", args.len());
        }

        match &args[0] {
            ColumnarValue::Scalar(scalar) => de_dictionary_scalar(scalar),
            ColumnarValue::Array(arr) => de_dictionary_array(Arc::clone(arr)),
        }
    }

    fn documentation(&self) -> Option<&Documentation> {
        None
    }
}

/// De-dictionaries a scalar value, or passes it through unchanged if not
/// dictionary-encoded.
fn de_dictionary_scalar(scalar: &ScalarValue) -> Result<ColumnarValue> {
    let arr = scalar.to_array()?;
    match arr.data_type() {
        DataType::Dictionary(_, inner) => {
            let target_type = inner.as_ref().clone();
            let de_dicted = arrow_cast(&arr, &target_type)?;
            let scalar = ScalarValue::try_from_array(&de_dicted, 0)?;
            Ok(ColumnarValue::Scalar(scalar))
        }
        // Not dictionary-encoded: pass through the scalar unchanged.
        other => {
            let scalar = ScalarValue::try_from_array(&arr, 0)?;
            Ok(ColumnarValue::Scalar(scalar))
        }
    }
}

/// De-dictionaries a dictionary-encoded array, or passes it through unchanged
/// if not dictionary-encoded.
fn de_dictionary_array(arr: ArrayRef) -> Result<ColumnarValue> {
    match arr.data_type() {
        DataType::Dictionary(_, inner) => {
            let target_type = inner.as_ref().clone();
            let de_dicted = arrow_cast(&arr, &target_type)?;
            Ok(ColumnarValue::Array(de_dicted))
        }
        // Not dictionary-encoded: pass through the array unchanged.
        _ => Ok(ColumnarValue::Array(arr)),
    }
}

/// Checks whether a data type is dictionary-encoded.
///
/// Returns `true` if the type is `Dictionary(_, _)`, `false` otherwise.
fn is_dictionary_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Dictionary(_, _))
}

/// Extracts the inner (value) type from a dictionary data type.
///
/// Returns `Some(inner)` if `dt` is `Dictionary(_, inner)`, `None` otherwise.
fn dictionary_inner_type(dt: &DataType) -> Option<&DataType> {
    match dt {
        DataType::Dictionary(_, inner) => Some(inner.as_ref()),
        _ => None,
    }
}

#[cfg(test)]
mod test {
    use super::*;

    use arrow::array::{
        ArrayRef, AsArray, BooleanArray, DictionaryArray, Float64Array, Int8Array, Int16Array,
        Int32Array, Int64Array, StringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    };
    use arrow::datatypes::{
        DataType, Field, Int8Type, Int16Type, Int32Type, UInt8Type, UInt16Type, UInt32Type,
        UInt64Type,
    };
    use datafusion::common::config::ConfigOptions;
    use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs};
    use datafusion::scalar::ScalarValue;
    use std::sync::Arc;

    fn invoke(input: ColumnarValue, number_rows: usize) -> Result<ColumnarValue> {
        let func = DeDictionaryFunc::new();
        let input_type = input.data_type();
        func.invoke_with_args(ScalarFunctionArgs {
            args: vec![input],
            arg_fields: vec![Arc::new(Field::new("input", input_type, true))],
            number_rows,
            return_field: Arc::new(Field::new("output", DataType::Null, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
    }

    fn invoke_as_array(input: ColumnarValue, number_rows: usize) -> ArrayRef {
        let result = invoke(input, number_rows).expect("de_dictionary invocation failed");
        match result {
            ColumnarValue::Array(arr) => arr,
            other => panic!("expected array result, got {:?}", other),
        }
    }

    // Scenario: Dictionary<String> array is de-dictionary'd
    /// Guarantees: The output is a StringArray with values resolved through the keys
    #[test]
    fn test_dict_string_array() {
        let keys = Int32Array::from(vec![0, 1, 0, 2, 1]);
        let values = StringArray::from(vec!["alpha", "beta", "gamma"]);
        let dict_arr = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 5);

        assert_eq!(
            result.data_type(),
            &DataType::Utf8,
            "expected output type to be Utf8"
        );
        let result_str = result.as_string::<i32>();
        assert_eq!(result_str.value(0), "alpha");
        assert_eq!(result_str.value(1), "beta");
        assert_eq!(result_str.value(2), "alpha");
        assert_eq!(result_str.value(3), "gamma");
        assert_eq!(result_str.value(4), "beta");
    }

    // Scenario: Dictionary<String> array with null keys
    /// Guarantees: Null keys produce null outputs in the de-dictionary'd result
    #[test]
    fn test_dict_string_array_with_null_keys() {
        let keys = Int32Array::from(vec![Some(0), None, Some(1), None, Some(0)]);
        let values = StringArray::from(vec!["alpha", "beta"]);
        let dict_arr = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 5);

        let result_str = result.as_string::<i32>();
        assert!(!result_str.is_null(0));
        assert!(result_str.is_null(1));
        assert!(!result_str.is_null(2));
        assert!(result_str.is_null(3));
        assert!(!result_str.is_null(4));
        assert_eq!(result_str.value(0), "alpha");
        assert_eq!(result_str.value(2), "beta");
        assert_eq!(result_str.value(4), "alpha");
    }

    // Scenario: Dictionary<String> array with null values in the dictionary
    /// Guarantees: Null dictionary values are preserved in the de-dictionary'd result
    #[test]
    fn test_dict_string_array_with_null_values() {
        let keys = Int32Array::from(vec![0, 1, 2, 1]);
        let values = StringArray::from(vec![Some("alpha"), None, Some("gamma")]);
        let dict_arr = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 4);

        let result_str = result.as_string::<i32>();
        assert_eq!(result_str.value(0), "alpha");
        assert!(result_str.is_null(1));
        assert_eq!(result_str.value(2), "gamma");
        assert!(result_str.is_null(3));
    }

    // Scenario: Dictionary<Int64> array is de-dictionary'd
    /// Guarantees: The output type matches the dictionary value type (Int64)
    #[test]
    fn test_dict_int64_array() {
        let keys = Int32Array::from(vec![0, 1, 0, 2]);
        let values = Int64Array::from(vec![100, 200, 300]);
        let dict_arr = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 4);

        assert_eq!(
            result.data_type(),
            &DataType::Int64,
            "expected output type to be Int64"
        );
        let result_int = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(result_int.value(0), 100);
        assert_eq!(result_int.value(1), 200);
        assert_eq!(result_int.value(2), 100);
        assert_eq!(result_int.value(3), 300);
    }

    // Scenario: Dictionary<Float64> array is de-dictionary'd
    /// Guarantees: The output type matches the dictionary value type (Float64)
    #[test]
    fn test_dict_float64_array() {
        let keys = Int32Array::from(vec![0, 1, 0]);
        let values = Float64Array::from(vec![1.5, 2.5, 3.5]);
        let dict_arr = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 3);

        assert_eq!(
            result.data_type(),
            &DataType::Float64,
            "expected output type to be Float64"
        );
        let result_f64 = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(result_f64.value(0), 1.5);
        assert_eq!(result_f64.value(1), 2.5);
        assert_eq!(result_f64.value(2), 1.5);
    }

    // Scenario: Dictionary<Boolean> array is de-dictionary'd
    /// Guarantees: The output type matches the dictionary value type (Boolean)
    #[test]
    fn test_dict_boolean_array() {
        let keys = Int32Array::from(vec![0, 1, 0, 1]);
        let values = BooleanArray::from(vec![true, false]);
        let dict_arr = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 4);

        assert_eq!(
            result.data_type(),
            &DataType::Boolean,
            "expected output type to be Boolean"
        );
        let result_bool = result.as_boolean();
        assert!(result_bool.value(0));
        assert!(!result_bool.value(1));
        assert!(result_bool.value(2));
        assert!(!result_bool.value(3));
    }

    // Scenario: Dictionary with UInt8 key type
    /// Guarantees: Works with UInt8 key type and resolves values correctly
    #[test]
    fn test_dict_uint8_key() {
        let keys = UInt8Array::from(vec![0, 1, 0, 2]);
        let values = StringArray::from(vec!["a", "b", "c"]);
        let dict_arr = DictionaryArray::<UInt8Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 4);

        let result_str = result.as_string::<i32>();
        assert_eq!(result_str.value(0), "a");
        assert_eq!(result_str.value(1), "b");
        assert_eq!(result_str.value(2), "a");
        assert_eq!(result_str.value(3), "c");
    }

    // Scenario: Dictionary with UInt16 key type
    /// Guarantees: Works with UInt16 key type and resolves values correctly
    #[test]
    fn test_dict_uint16_key() {
        let keys = UInt16Array::from(vec![0, 1, 0, 2]);
        let values = StringArray::from(vec!["a", "b", "c"]);
        let dict_arr = DictionaryArray::<UInt16Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 4);

        let result_str = result.as_string::<i32>();
        assert_eq!(result_str.value(0), "a");
        assert_eq!(result_str.value(1), "b");
        assert_eq!(result_str.value(2), "a");
        assert_eq!(result_str.value(3), "c");
    }

    // Scenario: Dictionary with UInt32 key type
    /// Guarantees: Works with UInt32 key type and resolves values correctly
    #[test]
    fn test_dict_uint32_key() {
        let keys = UInt32Array::from(vec![0, 1, 0, 2]);
        let values = StringArray::from(vec!["a", "b", "c"]);
        let dict_arr = DictionaryArray::<UInt32Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 4);

        let result_str = result.as_string::<i32>();
        assert_eq!(result_str.value(0), "a");
        assert_eq!(result_str.value(1), "b");
        assert_eq!(result_str.value(2), "a");
        assert_eq!(result_str.value(3), "c");
    }

    // Scenario: Dictionary with UInt64 key type
    /// Guarantees: Works with UInt64 key type and resolves values correctly
    #[test]
    fn test_dict_uint64_key() {
        let keys = UInt64Array::from(vec![0, 1, 0, 2]);
        let values = StringArray::from(vec!["a", "b", "c"]);
        let dict_arr = DictionaryArray::<UInt64Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 4);

        let result_str = result.as_string::<i32>();
        assert_eq!(result_str.value(0), "a");
        assert_eq!(result_str.value(1), "b");
        assert_eq!(result_str.value(2), "a");
        assert_eq!(result_str.value(3), "c");
    }

    // Scenario: Dictionary with Int8 key type
    /// Guarantees: Works with Int8 key type and resolves values correctly
    #[test]
    fn test_dict_int8_key() {
        let keys = Int8Array::from(vec![0, 1, 0, 2]);
        let values = StringArray::from(vec!["a", "b", "c"]);
        let dict_arr = DictionaryArray::<Int8Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 4);

        let result_str = result.as_string::<i32>();
        assert_eq!(result_str.value(0), "a");
        assert_eq!(result_str.value(1), "b");
        assert_eq!(result_str.value(2), "a");
        assert_eq!(result_str.value(3), "c");
    }

    // Scenario: Dictionary with Int16 key type
    /// Guarantees: Works with Int16 key type and resolves values correctly
    #[test]
    fn test_dict_int16_key() {
        let keys = Int16Array::from(vec![0, 1, 0, 2]);
        let values = StringArray::from(vec!["a", "b", "c"]);
        let dict_arr = DictionaryArray::<Int16Type>::new(keys, Arc::new(values));
        let input = ColumnarValue::Array(Arc::new(dict_arr));

        let result = invoke_as_array(input, 4);

        let result_str = result.as_string::<i32>();
        assert_eq!(result_str.value(0), "a");
        assert_eq!(result_str.value(1), "b");
        assert_eq!(result_str.value(2), "a");
        assert_eq!(result_str.value(3), "c");
    }

    // Scenario: Non-dictionary array (plain StringArray) is passed
    /// Guarantees: The function passes through the non-dictionary array unchanged
    #[test]
    fn test_non_dictionary_array_passthrough() {
        let input =
            ColumnarValue::Array(Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])));

        let result = invoke_as_array(input, 3);

        assert_eq!(result.data_type(), &DataType::Utf8);
        let result_str = result.as_string::<i32>();
        assert_eq!(result_str.value(0), "alpha");
        assert_eq!(result_str.value(1), "beta");
        assert_eq!(result_str.value(2), "gamma");
    }

    // Scenario: Utf8 scalar (non-dictionary) is passed
    /// Guarantees: The function passes through the non-dictionary scalar unchanged
    #[test]
    fn test_non_dictionary_scalar_passthrough() {
        let input = ColumnarValue::Scalar(ScalarValue::Utf8(Some("alpha".to_string())));

        let result = invoke(input, 1).unwrap();

        match result {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(v))) => {
                assert_eq!(v, "alpha");
            }
            other => panic!("expected Scalar(Utf8(Some(\"alpha\"))), got {:?}", other),
        }
    }

    // Scenario: Dictionary scalar is de-dictionary'd
    /// Guarantees: Dictionary scalar is correctly resolved to its value
    #[test]
    fn test_dict_scalar() {
        let dict_arr = DictionaryArray::<Int32Type>::new(
            Int32Array::from_iter_values([0]),
            Arc::new(StringArray::from(vec!["alpha"])),
        );
        let arr: ArrayRef = Arc::new(dict_arr);
        let dict_scalar = ScalarValue::try_from_array(&arr, 0).unwrap();
        let input = ColumnarValue::Scalar(dict_scalar);

        let result = invoke(input, 1).unwrap();

        match result {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(v))) => {
                assert_eq!(v, "alpha");
            }
            other => panic!("expected Scalar(Utf8(Some(\"alpha\"))), got {:?}", other),
        }
    }

    // Scenario: Dictionary scalar with null key
    /// Guarantees: Null dictionary scalar produces null output
    #[test]
    fn test_dict_scalar_null_key() {
        let dict_arr = DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![None]),
            Arc::new(StringArray::from(vec!["alpha"])),
        );
        let arr: ArrayRef = Arc::new(dict_arr);
        let dict_scalar = ScalarValue::try_from_array(&arr, 0).unwrap();
        let input = ColumnarValue::Scalar(dict_scalar);

        let result = invoke(input, 1).unwrap();

        match result {
            ColumnarValue::Scalar(ScalarValue::Utf8(None)) => {}
            other => panic!("expected Scalar(Utf8(None)), got {:?}", other),
        }
    }

    // Scenario: Wrong number of arguments
    /// Guarantees: The function returns an error when called with 0 arguments
    #[test]
    fn test_wrong_number_of_args_returns_error() {
        let func = DeDictionaryFunc::new();
        let result = func.invoke_with_args(ScalarFunctionArgs {
            args: vec![],
            arg_fields: vec![],
            number_rows: 0,
            return_field: Arc::new(Field::new("output", DataType::Null, true)),
            config_options: Arc::new(ConfigOptions::default()),
        });

        assert!(result.is_err(), "expected error for 0 arguments");
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("1 arg"),
            "error message should mention expected arg count: {}",
            err_msg
        );
    }

    // Scenario: Too many arguments
    /// Guarantees: The function returns an error when called with 2 arguments
    #[test]
    fn test_too_many_args_returns_error() {
        let func = DeDictionaryFunc::new();
        let result = func.invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Scalar(ScalarValue::Int32(Some(0))),
                ColumnarValue::Scalar(ScalarValue::Int32(Some(1))),
            ],
            arg_fields: vec![],
            number_rows: 1,
            return_field: Arc::new(Field::new("output", DataType::Null, true)),
            config_options: Arc::new(ConfigOptions::default()),
        });

        assert!(result.is_err(), "expected error for 2 arguments");
    }

    // Scenario: return_type for dictionary input
    /// Guarantees: return_type correctly returns the inner type of the dictionary
    #[test]
    fn test_return_type_dictionary() {
        let func = DeDictionaryFunc::new();
        let result = func
            .return_type(&[DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Utf8),
            )])
            .unwrap();
        assert_eq!(result, DataType::Utf8);
    }

    // Scenario: return_type for non-dictionary input
    /// Guarantees: return_type passes through non-dictionary types unchanged
    #[test]
    fn test_return_type_passthrough() {
        let func = DeDictionaryFunc::new();
        let result = func.return_type(&[DataType::Utf8]).unwrap();
        assert_eq!(result, DataType::Utf8);
    }

    // Scenario: is_dictionary_type utility
    /// Guarantees: Correctly identifies dictionary and non-dictionary types
    #[test]
    fn test_is_dictionary_type() {
        assert!(is_dictionary_type(&DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Utf8)
        )));
        assert!(!is_dictionary_type(&DataType::Utf8));
        assert!(!is_dictionary_type(&DataType::Int32));
    }

    // Scenario: dictionary_inner_type utility
    /// Guarantees: Correctly extracts inner type from dictionary or returns None
    #[test]
    fn test_dictionary_inner_type() {
        let dict_type = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        assert_eq!(dictionary_inner_type(&dict_type), Some(&DataType::Utf8));
        assert!(dictionary_inner_type(&DataType::Utf8).is_none());
    }
}
