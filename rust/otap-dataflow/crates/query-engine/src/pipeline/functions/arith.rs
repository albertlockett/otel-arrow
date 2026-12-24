// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Scalar UDF for AnyValue-aware arithmetic operations.
//!
//! AnyValue is an Arrow `StructArray` with a `"type"` field (UInt8) that
//! acts as a runtime discriminator for which variant column holds the actual
//! value. This UDF dispatches per-row based on that `type` tag, extracting the
//! appropriate numeric variant (`int` or `double`) and performing the requested
//! arithmetic.
//!
//! This UDF replaces DataFusion's built-in arithmetic operators (`+`, `-`, `*`,
//! `/`, `%`) for the query engine because the built-in operators do not know how
//! to operate on the AnyValue struct representation.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, StructArray, UInt8Array};
use arrow::datatypes::{DataType, Field};
use datafusion::common::exec_err;
use datafusion::error::Result;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Expr, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::scalar::ScalarValue;
use otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType;
use otel_arrow_dfe_pdata::schema::consts;

use crate::pipeline::project::anyval::is_any_value_data_type;

/// Scalar UDF implementation for AnyValue-aware arithmetic operations.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct AnyValArithFunc {
    operator: Operator,
    signature: Signature,
}

/// Wraps an expression tree with the `anyval_arith` call.
pub fn anyval_arith(left: Expr, operator: Operator, right: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(
            AnyValArithFunc::new(operator),
        ))),
        vec![left, right],
    ))
}

impl AnyValArithFunc {
    pub fn new(operator: Operator) -> Self {
        Self {
            operator,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    fn concrete_result_type(left: &DataType, right: &DataType, op: Operator) -> DataType {
        let left_base = match left {
            DataType::Dictionary(_, v) => v.as_ref(),
            other => other,
        };
        let right_base = match right {
            DataType::Dictionary(_, v) => v.as_ref(),
            other => other,
        };
        if matches!(op, Operator::Divide) {
            return DataType::Float64;
        }
        let is_left_int = left_base.is_integer();
        let is_left_double = matches!(left_base, DataType::Float64);
        let is_right_int = right_base.is_integer();
        let is_right_double = matches!(right_base, DataType::Float64);
        match (is_left_int, is_left_double, is_right_int, is_right_double) {
            (true, false, true, false) => {
                // Both int: return the left type (typically Int64 or Int32)
                left_base.clone()
            }
            (false, true, false, true) => DataType::Float64,
            _ => DataType::Float64,
        }
    }
}

fn i64_apply(left: i64, right: i64, op: Operator) -> i64 {
    match op {
        Operator::Plus => left + right,
        Operator::Minus => left - right,
        Operator::Multiply => left * right,
        Operator::Divide => left / right,
        Operator::Modulo => left % right,
        _ => panic!("unsupported arithmetic operator: {:?}", op),
    }
}

fn f64_apply(left: f64, right: f64, op: Operator) -> f64 {
    match op {
        Operator::Plus => left + right,
        Operator::Minus => left - right,
        Operator::Multiply => left * right,
        Operator::Divide => left / right,
        Operator::Modulo => left % right,
        _ => panic!("unsupported arithmetic operator: {:?}", op),
    }
}

/// Get an i64 value from an array at the given index, handling dictionary encoding.
fn get_i64_from_array(arr: &ArrayRef, i: usize) -> Option<i64> {
    if let Some(a) = arr.as_any().downcast_ref::<arrow::array::Int64Array>() {
        if a.is_null(i) { None } else { Some(a.value(i)) }
    } else if let Some(dict) = arr
        .as_any()
        .downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt16Type>>()
    {
        // Dictionary key at index i
        dict.key(i).and_then(|key| {
            let values = dict.values();
            if values.is_null(key) {
                None
            } else {
                values
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .map(|v| v.value(key))
            }
        })
    } else if let Some(dict) = arr
        .as_any()
        .downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt8Type>>()
    {
        dict.key(i).and_then(|key| {
            let values = dict.values();
            if values.is_null(key) {
                None
            } else {
                values
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .map(|v| v.value(key))
            }
        })
    } else {
        None
    }
}

/// Get an f64 value from an array at the given index, handling dictionary encoding.
fn get_f64_from_array(arr: &ArrayRef, i: usize) -> Option<f64> {
    if let Some(a) = arr.as_any().downcast_ref::<arrow::array::Float64Array>() {
        if a.is_null(i) { None } else { Some(a.value(i)) }
    } else {
        None
    }
}

fn anyval_struct_return_type(_lt: &DataType, _rt: &DataType) -> Result<DataType> {
    let fields: Vec<Arc<Field>> = vec![
        Arc::new(Field::new(consts::ATTRIBUTE_TYPE, DataType::UInt8, true)),
        Arc::new(Field::new(consts::ATTRIBUTE_INT, DataType::Int64, true)),
        Arc::new(Field::new(
            consts::ATTRIBUTE_DOUBLE,
            DataType::Float64,
            true,
        )),
    ];
    Ok(DataType::Struct(fields.into()))
}

fn concrete_arithmetic(
    left: &ColumnarValue,
    right: &ColumnarValue,
    operator: Operator,
    number_rows: usize,
) -> Result<ColumnarValue> {
    use arrow::array::{Float64Array, Int64Array};

    let ensure_array = |cv: &ColumnarValue| -> Result<ArrayRef> {
        Ok(match cv {
            ColumnarValue::Array(arr) => Arc::clone(arr),
            ColumnarValue::Scalar(scalar) => scalar.to_array()?,
        })
    };

    let mut left_arr = ensure_array(left)?;
    let mut right_arr = ensure_array(right)?;
    let left_len = left_arr.len();
    let right_len = right_arr.len();

    // Broadcast single-element arrays to match number_rows
    if left_len == 1 && right_len != 1 {
        let scalar = ScalarValue::try_from_array(&left_arr, 0)?;
        left_arr = scalar.to_array_of_size(number_rows)?;
    }
    if right_len == 1 && left_len != 1 {
        let scalar = ScalarValue::try_from_array(&right_arr, 0)?;
        right_arr = scalar.to_array_of_size(number_rows)?;
    }

    let left_base = match left_arr.data_type() {
        DataType::Dictionary(_, v) => v.as_ref(),
        dt => dt,
    };
    let right_base = match right_arr.data_type() {
        DataType::Dictionary(_, v) => v.as_ref(),
        dt => dt,
    };

    let is_left_int = left_base.is_integer();
    let is_left_double = matches!(left_base, DataType::Float64);
    let is_right_int = right_base.is_integer();
    let is_right_double = matches!(right_base, DataType::Float64);

    let is_both_int = is_left_int && is_right_int;

    let (left_casted, right_casted, target_type) = if is_both_int {
        // Cast both to Int64 for computation, then cast result back later
        let left_i64 = arrow::compute::cast(&left_arr, &DataType::Int64)
            .map_err(|e| datafusion::error::DataFusionError::ArrowError(Box::new(e), None))?;
        let right_i64 = arrow::compute::cast(&right_arr, &DataType::Int64)
            .map_err(|e| datafusion::error::DataFusionError::ArrowError(Box::new(e), None))?;
        (left_i64, right_i64, left_base.clone()) // result type = left type
    } else if is_left_int && is_right_double {
        let casted = arrow::compute::cast(&left_arr, &DataType::Float64)
            .map_err(|e| datafusion::error::DataFusionError::ArrowError(Box::new(e), None))?;
        (casted, right_arr.clone(), DataType::Float64)
    } else if is_left_double && is_right_int {
        let casted = arrow::compute::cast(&right_arr, &DataType::Float64)
            .map_err(|e| datafusion::error::DataFusionError::ArrowError(Box::new(e), None))?;
        (left_arr.clone(), casted, DataType::Float64)
    } else if is_left_double && is_right_double {
        (left_arr.clone(), right_arr.clone(), DataType::Float64)
    } else {
        return exec_err!(
            "Unsupported concrete arithmetic between types: {:?} and {:?}",
            left_base,
            right_base
        );
    };

    // Compute type is always Int64 (for integer args) or Float64 (for double args)
    let compute_f64 = !is_both_int;
    let is_scalar = left_len == 1 && right_len == 1;
    let final_type = if compute_f64 {
        DataType::Float64
    } else {
        left_base.clone() // e.g. Int32, Int64, etc.
    };

    if compute_f64 {
        let result: Vec<Option<f64>> = (0..number_rows)
            .map(|i| {
                let ld_opt = get_f64_from_array(&left_casted, i);
                let rd_opt = get_f64_from_array(&right_casted, i);
                match (ld_opt, rd_opt) {
                    (Some(ld), Some(rd)) => Some(f64_apply(ld, rd, operator)),
                    _ => None,
                }
            })
            .collect();
        let arr = Arc::new(Float64Array::from(result.clone())) as ArrayRef;
        let arr = if arr.data_type() != &final_type {
            arrow::compute::cast(&arr, &final_type)
                .map_err(|e| datafusion::error::DataFusionError::ArrowError(Box::new(e), None))?
        } else {
            arr
        };
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&arr, 0)?))
        } else {
            Ok(ColumnarValue::Array(arr))
        }
    } else {
        let result: Vec<Option<i64>> = (0..number_rows)
            .map(|i| {
                let li_opt = get_i64_from_array(&left_casted, i);
                let ri_opt = get_i64_from_array(&right_casted, i);
                match (li_opt, ri_opt) {
                    (Some(li), Some(ri)) => Some(i64_apply(li, ri, operator)),
                    _ => None,
                }
            })
            .collect();
        let arr = Arc::new(Int64Array::from(result.clone())) as ArrayRef;
        // Cast back to the original integer type (e.g. Int32)
        let arr = if arr.data_type() != &final_type {
            arrow::compute::cast(&arr, &final_type)
                .map_err(|e| datafusion::error::DataFusionError::ArrowError(Box::new(e), None))?
        } else {
            arr
        };
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&arr, 0)?))
        } else {
            Ok(ColumnarValue::Array(arr))
        }
    }
}

/// Extract a concrete scalar's type tag and numeric value for arithmetic.
///
/// Returns `(type_discriminant, int_val, double_val)` where:
/// - type_discriminant is `AttributeValueType::Int` or `Double`
/// - int_val/double_val holds the scalar's value (the non-matching field is 0)
fn scalar_anyval_parts(scalar: &ScalarValue) -> (u8, i64, f64) {
    match scalar {
        ScalarValue::Int64(Some(v)) => (AttributeValueType::Int as u8, *v, 0.0),
        ScalarValue::Int64(None) => (AttributeValueType::Double as u8, 0, 0.0),
        ScalarValue::Float64(Some(v)) => (AttributeValueType::Double as u8, 0, *v),
        ScalarValue::Float64(None) => (AttributeValueType::Double as u8, 0, 0.0),
        // Int32 and other integer types promoted to Double
        sv if sv.data_type().is_integer() => {
            let arr = scalar.to_array().unwrap();
            let arr = if arr.len() == 1 { arr } else { arr.slice(0, 1) };
            let val: i64 = if let Some(a) = arr.as_any().downcast_ref::<arrow::array::Int64Array>()
            {
                if a.is_null(0) { 0 } else { a.value(0) }
            } else if let Some(a) = arr.as_any().downcast_ref::<arrow::array::Int32Array>() {
                if a.is_null(0) { 0 } else { a.value(0) as i64 }
            } else {
                0
            };
            (AttributeValueType::Double as u8, 0, val as f64)
        }
        _ => unreachable!(
            "concrete numeric types should be handled by both_concrete path, not anyval_arith"
        ),
    }
}

/// Arithmetic dispatch when one side is an AnyValue struct array and the other
/// is a concrete scalar value.
///
/// `left_anyval` and `right_anyval` are both AnyValue StructArrays (used when
/// both sides are arrays/scalars that have been converted).
fn dispatch_anyval_arith_mixed(
    left_arr: &ArrayRef,
    right_type: u8,
    right_val_i: i64,
    right_val_d: f64,
    operator: Operator,
    num_rows: usize,
) -> Result<ArrayRef> {
    let left_anyval_arr = left_arr
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(format!(
                "anyval_arith: left argument expected AnyValue struct, got {:?}",
                left_arr.data_type()
            ))
        })?;

    let left_type_arr = left_anyval_arr
        .column_by_name(consts::ATTRIBUTE_TYPE)
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "anyval_arith: AnyValue struct missing 'type' field (left)".to_string(),
            )
        })?
        .as_any()
        .downcast_ref::<UInt8Array>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "anyval_arith: 'type' field expected UInt8 (left)".to_string(),
            )
        })?;

    let left_int_col = left_anyval_arr
        .column_by_name(consts::ATTRIBUTE_INT)
        .cloned();
    let left_double_col = left_anyval_arr
        .column_by_name(consts::ATTRIBUTE_DOUBLE)
        .cloned();

    let right_is_int = right_type == AttributeValueType::Int as u8;

    let mut result_type_builder = arrow::array::UInt8Builder::with_capacity(num_rows);
    let mut result_int_builder = arrow::array::Int64Builder::with_capacity(num_rows);
    let mut result_double_builder = arrow::array::Float64Builder::with_capacity(num_rows);

    for i in 0..num_rows {
        if !left_anyval_arr.is_valid(i) || left_type_arr.is_null(i) {
            result_type_builder.append_null();
            result_int_builder.append_null();
            result_double_builder.append_null();
            continue;
        }

        let left_type_val = left_type_arr.value(i);

        let (left_is_int, left_val_i, left_val_d): (bool, i64, f64) = match left_type_val {
            t if t == AttributeValueType::Int as u8 => {
                let v = left_int_col.as_ref().and_then(|c| get_i64_from_array(c, i));
                (true, v.unwrap_or(0), 0.0)
            }
            t if t == AttributeValueType::Double as u8 => {
                let v = left_double_col
                    .as_ref()
                    .and_then(|c| get_f64_from_array(c, i));
                (false, 0, v.unwrap_or(0.0))
            }
            other => {
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "anyval_arith: unsupported left value type {} at row {}",
                    other, i
                )));
            }
        };

        // Right side is a concrete scalar (always valid, always present)
        let right_val_i = right_val_i;
        let right_val_d = right_val_d;

        let use_double = !left_is_int || !right_is_int;
        if use_double {
            let ld = if left_is_int {
                left_val_i as f64
            } else {
                left_val_d
            };
            let rd = if right_is_int {
                right_val_i as f64
            } else {
                right_val_d
            };
            result_type_builder.append_value(AttributeValueType::Double as u8);
            result_int_builder.append_null();
            result_double_builder.append_value(f64_apply(ld, rd, operator));
        } else {
            result_type_builder.append_value(AttributeValueType::Int as u8);
            result_int_builder.append_value(i64_apply(left_val_i, right_val_i, operator));
            result_double_builder.append_null();
        }
    }

    let fields: Vec<Arc<Field>> = vec![
        Arc::new(Field::new(consts::ATTRIBUTE_TYPE, DataType::UInt8, true)),
        Arc::new(Field::new(consts::ATTRIBUTE_INT, DataType::Int64, true)),
        Arc::new(Field::new(
            consts::ATTRIBUTE_DOUBLE,
            DataType::Float64,
            true,
        )),
    ];

    let columns: Vec<ArrayRef> = vec![
        Arc::new(result_type_builder.finish()),
        Arc::new(result_int_builder.finish()),
        Arc::new(result_double_builder.finish()),
    ];

    Ok(Arc::new(StructArray::new(fields.into(), columns, None)))
}

/// Symmetric variant of [`dispatch_anyval_arith_mixed`] when the scalar is on the left.
fn dispatch_anyval_arith_mixed_left(
    left_type: u8,
    left_val_i: i64,
    left_val_d: f64,
    right_arr: &ArrayRef,
    operator: Operator,
    num_rows: usize,
) -> Result<ArrayRef> {
    let right_anyval_arr = right_arr
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(format!(
                "anyval_arith: right argument expected AnyValue struct, got {:?}",
                right_arr.data_type()
            ))
        })?;

    let right_type_arr = right_anyval_arr
        .column_by_name(consts::ATTRIBUTE_TYPE)
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "anyval_arith: AnyValue struct missing 'type' field (right)".to_string(),
            )
        })?
        .as_any()
        .downcast_ref::<UInt8Array>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "anyval_arith: 'type' field expected UInt8 (right)".to_string(),
            )
        })?;

    let right_int_col = right_anyval_arr
        .column_by_name(consts::ATTRIBUTE_INT)
        .cloned();
    let right_double_col = right_anyval_arr
        .column_by_name(consts::ATTRIBUTE_DOUBLE)
        .cloned();

    let left_is_int = left_type == AttributeValueType::Int as u8;

    let mut result_type_builder = arrow::array::UInt8Builder::with_capacity(num_rows);
    let mut result_int_builder = arrow::array::Int64Builder::with_capacity(num_rows);
    let mut result_double_builder = arrow::array::Float64Builder::with_capacity(num_rows);

    for i in 0..num_rows {
        if !right_anyval_arr.is_valid(i) || right_type_arr.is_null(i) {
            result_type_builder.append_null();
            result_int_builder.append_null();
            result_double_builder.append_null();
            continue;
        }

        let right_type_val = right_type_arr.value(i);

        let (right_is_int, right_val_i, right_val_d): (bool, i64, f64) = match right_type_val {
            t if t == AttributeValueType::Int as u8 => {
                let v = right_int_col
                    .as_ref()
                    .and_then(|c| get_i64_from_array(c, i));
                (true, v.unwrap_or(0), 0.0)
            }
            t if t == AttributeValueType::Double as u8 => {
                let v = right_double_col
                    .as_ref()
                    .and_then(|c| get_f64_from_array(c, i));
                (false, 0, v.unwrap_or(0.0))
            }
            other => {
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "anyval_arith: unsupported right value type {} at row {}",
                    other, i
                )));
            }
        };

        let left_is_int = left_is_int;
        let left_val_i = left_val_i;
        let left_val_d = left_val_d;

        let use_double = !left_is_int || !right_is_int;
        if use_double {
            let ld = if left_is_int {
                left_val_i as f64
            } else {
                left_val_d
            };
            let rd = if right_is_int {
                right_val_i as f64
            } else {
                right_val_d
            };
            result_type_builder.append_value(AttributeValueType::Double as u8);
            result_int_builder.append_null();
            result_double_builder.append_value(f64_apply(ld, rd, operator));
        } else {
            result_type_builder.append_value(AttributeValueType::Int as u8);
            result_int_builder.append_value(i64_apply(left_val_i, right_val_i, operator));
            result_double_builder.append_null();
        }
    }

    let fields: Vec<Arc<Field>> = vec![
        Arc::new(Field::new(consts::ATTRIBUTE_TYPE, DataType::UInt8, true)),
        Arc::new(Field::new(consts::ATTRIBUTE_INT, DataType::Int64, true)),
        Arc::new(Field::new(
            consts::ATTRIBUTE_DOUBLE,
            DataType::Float64,
            true,
        )),
    ];

    let columns: Vec<ArrayRef> = vec![
        Arc::new(result_type_builder.finish()),
        Arc::new(result_int_builder.finish()),
        Arc::new(result_double_builder.finish()),
    ];

    Ok(Arc::new(StructArray::new(fields.into(), columns, None)))
}

fn dispatch_anyval_arithmetic(
    left_arr: &ArrayRef,
    right_arr: &ArrayRef,
    operator: Operator,
    num_rows: usize,
) -> Result<ArrayRef> {
    let left_anyval_arr = left_arr
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(format!(
                "anyval_arith: left argument expected AnyValue struct, got {:?}",
                left_arr.data_type()
            ))
        })?;

    let right_anyval_arr = right_arr
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(format!(
                "anyval_arith: right argument expected AnyValue struct, got {:?}",
                right_arr.data_type()
            ))
        })?;

    if num_rows != left_anyval_arr.len() || num_rows != right_anyval_arr.len() {
        return Err(datafusion::error::DataFusionError::Execution(format!(
            "anyval_arith: left and right arrays have different lengths ({}, {}, {})",
            left_anyval_arr.len(),
            right_anyval_arr.len(),
            num_rows
        )));
    }

    let left_type_arr = left_anyval_arr
        .column_by_name(consts::ATTRIBUTE_TYPE)
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "anyval_arith: AnyValue struct missing 'type' field (left)".to_string(),
            )
        })?
        .as_any()
        .downcast_ref::<UInt8Array>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "anyval_arith: 'type' field expected UInt8 (left)".to_string(),
            )
        })?;

    let right_type_arr = right_anyval_arr
        .column_by_name(consts::ATTRIBUTE_TYPE)
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "anyval_arith: AnyValue struct missing 'type' field (right)".to_string(),
            )
        })?
        .as_any()
        .downcast_ref::<UInt8Array>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "anyval_arith: 'type' field expected UInt8 (right)".to_string(),
            )
        })?;

    let left_int_col = left_anyval_arr
        .column_by_name(consts::ATTRIBUTE_INT)
        .cloned();
    let left_double_col = left_anyval_arr
        .column_by_name(consts::ATTRIBUTE_DOUBLE)
        .cloned();
    let right_int_col = right_anyval_arr
        .column_by_name(consts::ATTRIBUTE_INT)
        .cloned();
    let right_double_col = right_anyval_arr
        .column_by_name(consts::ATTRIBUTE_DOUBLE)
        .cloned();

    let mut result_type_builder = arrow::array::UInt8Builder::with_capacity(num_rows);
    let mut result_int_builder = arrow::array::Int64Builder::with_capacity(num_rows);
    let mut result_double_builder = arrow::array::Float64Builder::with_capacity(num_rows);

    for i in 0..num_rows {
        if !left_anyval_arr.is_valid(i)
            || !right_anyval_arr.is_valid(i)
            || left_type_arr.is_null(i)
            || right_type_arr.is_null(i)
        {
            result_type_builder.append_null();
            result_int_builder.append_null();
            result_double_builder.append_null();
            continue;
        }

        let left_type_val = left_type_arr.value(i);
        let right_type_val = right_type_arr.value(i);

        let (left_is_int, left_val_i, left_val_d): (bool, i64, f64) = match left_type_val {
            t if t == AttributeValueType::Int as u8 => {
                let v = left_int_col.as_ref().and_then(|c| get_i64_from_array(c, i));
                (true, v.unwrap_or(0), 0.0)
            }
            t if t == AttributeValueType::Double as u8 => {
                let v = left_double_col
                    .as_ref()
                    .and_then(|c| get_f64_from_array(c, i));
                (false, 0, v.unwrap_or(0.0))
            }
            other => {
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "anyval_arith: unsupported left value type {} at row {}",
                    other, i
                )));
            }
        };

        let (right_is_int, right_val_i, right_val_d): (bool, i64, f64) = match right_type_val {
            t if t == AttributeValueType::Int as u8 => {
                let v = right_int_col
                    .as_ref()
                    .and_then(|c| get_i64_from_array(c, i));
                (true, v.unwrap_or(0), 0.0)
            }
            t if t == AttributeValueType::Double as u8 => {
                let v = right_double_col
                    .as_ref()
                    .and_then(|c| get_f64_from_array(c, i));
                (false, 0, v.unwrap_or(0.0))
            }
            other => {
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "anyval_arith: unsupported right value type {} at row {}",
                    other, i
                )));
            }
        };

        let use_double = !left_is_int || !right_is_int;
        if use_double {
            let ld = if left_is_int {
                left_val_i as f64
            } else {
                left_val_d
            };
            let rd = if right_is_int {
                right_val_i as f64
            } else {
                right_val_d
            };
            result_type_builder.append_value(AttributeValueType::Double as u8);
            result_int_builder.append_null();
            result_double_builder.append_value(f64_apply(ld, rd, operator));
        } else {
            result_type_builder.append_value(AttributeValueType::Int as u8);
            result_int_builder.append_value(i64_apply(left_val_i, right_val_i, operator));
            result_double_builder.append_null();
        }
    }

    let fields: Vec<Arc<Field>> = vec![
        Arc::new(Field::new(consts::ATTRIBUTE_TYPE, DataType::UInt8, true)),
        Arc::new(Field::new(consts::ATTRIBUTE_INT, DataType::Int64, true)),
        Arc::new(Field::new(
            consts::ATTRIBUTE_DOUBLE,
            DataType::Float64,
            true,
        )),
    ];

    let columns: Vec<ArrayRef> = vec![
        Arc::new(result_type_builder.finish()),
        Arc::new(result_int_builder.finish()),
        Arc::new(result_double_builder.finish()),
    ];

    Ok(Arc::new(StructArray::new(fields.into(), columns, None)))
}

impl ScalarUDFImpl for AnyValArithFunc {
    fn name(&self) -> &str {
        "anyval_arith"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let both_concrete = !is_any_value_data_type(&arg_types[0])
            && !is_any_value_data_type(&arg_types[1])
            && (arg_types[0].is_integer() || matches!(arg_types[0], DataType::Float64))
            && (arg_types[1].is_integer() || matches!(arg_types[1], DataType::Float64));
        if both_concrete {
            Ok(Self::concrete_result_type(
                &arg_types[0],
                &arg_types[1],
                self.operator,
            ))
        } else {
            anyval_struct_return_type(&arg_types[0], &arg_types[1])
        }
    }

    fn invoke_with_args(&self, scalar_args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let args = &scalar_args.args;
        if args.len() != 2 {
            return exec_err!(
                "{} function requires 2 arguments, found {}",
                self.name(),
                args.len()
            );
        }

        let left = &args[0];
        let right = &args[1];
        let left_data_type = left.data_type();
        let right_data_type = right.data_type();

        let both_concrete = !is_any_value_data_type(&left_data_type)
            && !is_any_value_data_type(&right_data_type)
            && (left_data_type.is_integer() || matches!(left_data_type, DataType::Float64))
            && (right_data_type.is_integer() || matches!(right_data_type, DataType::Float64));

        if both_concrete {
            return concrete_arithmetic(left, right, self.operator, scalar_args.number_rows);
        }

        match (left, right) {
            (ColumnarValue::Array(l), ColumnarValue::Array(r)) => Ok(ColumnarValue::Array(
                dispatch_anyval_arithmetic(l, r, self.operator, scalar_args.number_rows)?,
            )),
            (ColumnarValue::Scalar(l), ColumnarValue::Scalar(r)) => {
                let result =
                    dispatch_anyval_arithmetic(&l.to_array()?, &r.to_array()?, self.operator, 1)?;
                let scalar = ScalarValue::try_from_array(&result, 0)?;
                Ok(ColumnarValue::Scalar(scalar))
            }
            (ColumnarValue::Array(arr), ColumnarValue::Scalar(scalar)) => {
                let (right_type, right_i, right_d) = scalar_anyval_parts(scalar);
                Ok(ColumnarValue::Array(dispatch_anyval_arith_mixed(
                    arr,
                    right_type,
                    right_i,
                    right_d,
                    self.operator,
                    arr.len(),
                )?))
            }
            (ColumnarValue::Scalar(scalar), ColumnarValue::Array(arr)) => {
                let (left_type, left_i, left_d) = scalar_anyval_parts(scalar);
                Ok(ColumnarValue::Array(dispatch_anyval_arith_mixed_left(
                    left_type,
                    left_i,
                    left_d,
                    arr,
                    self.operator,
                    arr.len(),
                )?))
            }
        }
    }

    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, StructArray, UInt8Array};
    use arrow::datatypes::Fields;

    fn make_anyval_struct(
        types: &[u8],
        int_vals: &[Option<i64>],
        double_vals: &[Option<f64>],
    ) -> ArrayRef {
        let fields = vec![
            Field::new(consts::ATTRIBUTE_TYPE, DataType::UInt8, false),
            Field::new(consts::ATTRIBUTE_INT, DataType::Int64, true),
            Field::new(consts::ATTRIBUTE_DOUBLE, DataType::Float64, true),
        ];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(UInt8Array::from(types.to_vec())) as ArrayRef,
            Arc::new(Int64Array::from(int_vals.to_vec())) as ArrayRef,
            Arc::new(Float64Array::from(double_vals.to_vec())) as ArrayRef,
        ];
        Arc::new(StructArray::new(Fields::from(fields), columns, None))
    }

    /// Scenario: int + int via AnyValue arithmetic
    /// Guarantees: the result is int for all rows with correct values (2+2=4, 4+4=8)
    #[test]
    fn test_int_plus_int() {
        let udf = AnyValArithFunc::new(Operator::Plus);
        let arg_fields: Vec<_> = vec![
            make_anyval_struct(&[2, 2], &[Some(2), Some(4)], &[None, None])
                .data_type()
                .clone(),
            make_anyval_struct(&[2, 2], &[Some(2), Some(4)], &[None, None])
                .data_type()
                .clone(),
        ]
        .into_iter()
        .map(|dt: DataType| Field::new("arg", dt, true).into())
        .collect::<Vec<Arc<Field>>>();

        let left = ColumnarValue::Array(make_anyval_struct(
            &[2, 2],
            &[Some(2), Some(4)],
            &[None, None],
        ));
        let right = ColumnarValue::Array(make_anyval_struct(
            &[2, 2],
            &[Some(2), Some(4)],
            &[None, None],
        ));
        let rt = anyval_struct_return_type(&arg_fields[0].data_type(), &arg_fields[1].data_type())
            .unwrap();

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", rt, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Array(arr) => {
                let struct_arr = arr.as_any().downcast_ref::<StructArray>().unwrap();
                assert_eq!(struct_arr.len(), 2);
                let type_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_TYPE)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt8Array>()
                    .unwrap();
                assert_eq!(type_arr.value(0), 2);
                assert_eq!(type_arr.value(1), 2);
                let int_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_INT)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(int_arr.value(0), 4);
                assert_eq!(int_arr.value(1), 8);
            }
            _ => panic!("expected array result"),
        }
    }

    /// Scenario: double + double via AnyValue arithmetic
    /// Guarantees: the result is double for all rows (5.14*2=10.28, 4.18*2=8.36)
    #[test]
    fn test_double_plus_double() {
        let udf = AnyValArithFunc::new(Operator::Plus);
        let arg_fields: Vec<_> = vec![
            make_anyval_struct(&[3, 3], &[None, None], &[Some(5.14), Some(4.18)])
                .data_type()
                .clone(),
            make_anyval_struct(&[3, 3], &[None, None], &[Some(5.14), Some(4.18)])
                .data_type()
                .clone(),
        ]
        .into_iter()
        .map(|dt: DataType| Field::new("arg", dt, true).into())
        .collect::<Vec<Arc<Field>>>();

        let left = ColumnarValue::Array(make_anyval_struct(
            &[3, 3],
            &[None, None],
            &[Some(5.14), Some(4.18)],
        ));
        let right = ColumnarValue::Array(make_anyval_struct(
            &[3, 3],
            &[None, None],
            &[Some(5.14), Some(4.18)],
        ));
        let rt = anyval_struct_return_type(&arg_fields[0].data_type(), &arg_fields[1].data_type())
            .unwrap();

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", rt, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Array(arr) => {
                let struct_arr = arr.as_any().downcast_ref::<StructArray>().unwrap();
                let type_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_TYPE)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt8Array>()
                    .unwrap();
                assert_eq!(type_arr.value(0), 3);
                assert_eq!(type_arr.value(1), 3);
                let double_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_DOUBLE)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert!((double_arr.value(0) - 10.28).abs() < 0.001);
                assert!((double_arr.value(1) - 8.36).abs() < 0.001);
            }
            _ => panic!("expected array result"),
        }
    }

    /// Scenario: int + double via AnyValue arithmetic (mixed types per row)
    /// Guarantees: int rows promote to double in result
    #[test]
    fn test_int_plus_double() {
        let udf = AnyValArithFunc::new(Operator::Plus);
        let arg_fields: Vec<_> = vec![
            make_anyval_struct(&[2, 3], &[Some(2), None], &[None, Some(5.14)])
                .data_type()
                .clone(),
            make_anyval_struct(&[2, 3], &[Some(2), None], &[None, Some(5.14)])
                .data_type()
                .clone(),
        ]
        .into_iter()
        .map(|dt: DataType| Field::new("arg", dt, true).into())
        .collect::<Vec<Arc<Field>>>();

        let left = ColumnarValue::Array(make_anyval_struct(
            &[2, 3],
            &[Some(2), None],
            &[None, Some(5.14)],
        ));
        let right = ColumnarValue::Array(make_anyval_struct(
            &[2, 3],
            &[Some(2), None],
            &[None, Some(5.14)],
        ));
        let rt = anyval_struct_return_type(&arg_fields[0].data_type(), &arg_fields[1].data_type())
            .unwrap();

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", rt, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Array(arr) => {
                let struct_arr = arr.as_any().downcast_ref::<StructArray>().unwrap();
                let type_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_TYPE)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt8Array>()
                    .unwrap();
                assert_eq!(type_arr.value(0), 2); // Int
                assert_eq!(type_arr.value(1), 3); // Double
                let int_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_INT)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(int_arr.value(0), 4); // 2+2
                assert!(int_arr.is_null(1)); // promoted to double
                let double_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_DOUBLE)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert!(double_arr.is_null(0)); // int result doesn't use double
                assert!((double_arr.value(1) - 10.28).abs() < 0.001);
            }
            _ => panic!("expected array result"),
        }
    }

    /// Scenario: subtract via AnyValue arithmetic
    /// Guarantees: int - int = int with correct values (10-3=7, 7-2=5)
    #[test]
    fn test_int_minus_int() {
        let udf = AnyValArithFunc::new(Operator::Minus);
        let arg_fields: Vec<_> = vec![
            make_anyval_struct(&[2, 2], &[Some(10), Some(7)], &[None, None])
                .data_type()
                .clone(),
            make_anyval_struct(&[2, 2], &[Some(3), Some(2)], &[None, None])
                .data_type()
                .clone(),
        ]
        .into_iter()
        .map(|dt: DataType| Field::new("arg", dt, true).into())
        .collect::<Vec<Arc<Field>>>();

        let left = ColumnarValue::Array(make_anyval_struct(
            &[2, 2],
            &[Some(10), Some(7)],
            &[None, None],
        ));
        let right = ColumnarValue::Array(make_anyval_struct(
            &[2, 2],
            &[Some(3), Some(2)],
            &[None, None],
        ));
        let rt = anyval_struct_return_type(&arg_fields[0].data_type(), &arg_fields[1].data_type())
            .unwrap();

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", rt, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Array(arr) => {
                let struct_arr = arr.as_any().downcast_ref::<StructArray>().unwrap();
                let int_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_INT)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(int_arr.value(0), 7); // 10-3
                assert_eq!(int_arr.value(1), 5); // 7-2
            }
            _ => panic!("expected array result"),
        }
    }

    /// Scenario: multiply via AnyValue arithmetic
    /// Guarantees: double * double = double with correct values (3.0*2.0=6.0, 2.5*4.0=10.0)
    #[test]
    fn test_double_multiply_double() {
        let udf = AnyValArithFunc::new(Operator::Multiply);
        let arg_fields: Vec<_> = vec![
            make_anyval_struct(&[3, 3], &[None, None], &[Some(3.0), Some(2.5)])
                .data_type()
                .clone(),
            make_anyval_struct(&[3, 3], &[None, None], &[Some(2.0), Some(4.0)])
                .data_type()
                .clone(),
        ]
        .into_iter()
        .map(|dt: DataType| Field::new("arg", dt, true).into())
        .collect::<Vec<Arc<Field>>>();

        let left = ColumnarValue::Array(make_anyval_struct(
            &[3, 3],
            &[None, None],
            &[Some(3.0), Some(2.5)],
        ));
        let right = ColumnarValue::Array(make_anyval_struct(
            &[3, 3],
            &[None, None],
            &[Some(2.0), Some(4.0)],
        ));
        let rt = anyval_struct_return_type(&arg_fields[0].data_type(), &arg_fields[1].data_type())
            .unwrap();

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", rt, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Array(arr) => {
                let struct_arr = arr.as_any().downcast_ref::<StructArray>().unwrap();
                let double_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_DOUBLE)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert!((double_arr.value(0) - 6.0).abs() < 0.001);
                assert!((double_arr.value(1) - 10.0).abs() < 0.001);
            }
            _ => panic!("expected array result"),
        }
    }

    /// Scenario: divide via AnyValue arithmetic
    /// Guarantees: int / int = int with correct values (10/2=5, 7/3=2)
    #[test]
    fn test_int_divide_int() {
        let udf = AnyValArithFunc::new(Operator::Divide);
        let arg_fields: Vec<_> = vec![
            make_anyval_struct(&[2, 2], &[Some(10), Some(7)], &[None, None])
                .data_type()
                .clone(),
            make_anyval_struct(&[2, 2], &[Some(2), Some(3)], &[None, None])
                .data_type()
                .clone(),
        ]
        .into_iter()
        .map(|dt: DataType| Field::new("arg", dt, true).into())
        .collect::<Vec<Arc<Field>>>();

        let left = ColumnarValue::Array(make_anyval_struct(
            &[2, 2],
            &[Some(10), Some(7)],
            &[None, None],
        ));
        let right = ColumnarValue::Array(make_anyval_struct(
            &[2, 2],
            &[Some(2), Some(3)],
            &[None, None],
        ));
        let rt = anyval_struct_return_type(&arg_fields[0].data_type(), &arg_fields[1].data_type())
            .unwrap();

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", rt, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Array(arr) => {
                let struct_arr = arr.as_any().downcast_ref::<StructArray>().unwrap();
                let int_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_INT)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(int_arr.value(0), 5); // 10/2
                assert_eq!(int_arr.value(1), 2); // 7/3
            }
            _ => panic!("expected array result"),
        }
    }

    /// Scenario: modulo via AnyValue arithmetic
    /// Guarantees: int % int = int with correct values (10%3=1, 7%4=3)
    #[test]
    fn test_int_modulo_int() {
        let udf = AnyValArithFunc::new(Operator::Modulo);
        let arg_fields: Vec<_> = vec![
            make_anyval_struct(&[2, 2], &[Some(10), Some(7)], &[None, None])
                .data_type()
                .clone(),
            make_anyval_struct(&[2, 2], &[Some(3), Some(4)], &[None, None])
                .data_type()
                .clone(),
        ]
        .into_iter()
        .map(|dt: DataType| Field::new("arg", dt, true).into())
        .collect::<Vec<Arc<Field>>>();

        let left = ColumnarValue::Array(make_anyval_struct(
            &[2, 2],
            &[Some(10), Some(7)],
            &[None, None],
        ));
        let right = ColumnarValue::Array(make_anyval_struct(
            &[2, 2],
            &[Some(3), Some(4)],
            &[None, None],
        ));
        let rt = anyval_struct_return_type(&arg_fields[0].data_type(), &arg_fields[1].data_type())
            .unwrap();

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", rt, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Array(arr) => {
                let struct_arr = arr.as_any().downcast_ref::<StructArray>().unwrap();
                let int_arr = struct_arr
                    .column_by_name(consts::ATTRIBUTE_INT)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(int_arr.value(0), 1); // 10 % 3
                assert_eq!(int_arr.value(1), 3); // 7 % 4
            }
            _ => panic!("expected array result"),
        }
    }

    /// Scenario: non-numeric type in AnyValue → runtime error
    /// Guarantees: string type at row 0 causes an error
    #[test]
    fn test_string_type_returns_error() {
        let udf = AnyValArithFunc::new(Operator::Plus);
        let arg_fields: Vec<_> = vec![
            make_anyval_struct(&[1, 2], &[None, Some(4)], &[None, None])
                .data_type()
                .clone(),
            make_anyval_struct(&[2, 2], &[Some(2), Some(4)], &[None, None])
                .data_type()
                .clone(),
        ]
        .into_iter()
        .map(|dt: DataType| Field::new("arg", dt, true).into())
        .collect::<Vec<Arc<Field>>>();

        let left =
            ColumnarValue::Array(make_anyval_struct(&[1, 2], &[None, Some(4)], &[None, None]));
        let right = ColumnarValue::Array(make_anyval_struct(
            &[2, 2],
            &[Some(2), Some(4)],
            &[None, None],
        ));
        let rt = anyval_struct_return_type(&arg_fields[0].data_type(), &arg_fields[1].data_type())
            .unwrap();

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", rt, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args);
        assert!(result.is_err(), "expected error for non-numeric type");
    }

    /// Scenario: concrete int64 + concrete int64 (no AnyValue)
    /// Guarantees: result is concrete int64, not AnyValue struct
    #[test]
    fn test_concrete_int64_plus_int64() {
        let udf = AnyValArithFunc::new(Operator::Plus);
        let arg_fields: Vec<_> = vec![
            Field::new("arg", DataType::Int64, true).into(),
            Field::new("arg", DataType::Int64, true).into(),
        ];
        let left =
            ColumnarValue::Array(Arc::new(Int64Array::from(vec![Some(2), Some(4)])) as ArrayRef);
        let right =
            ColumnarValue::Array(Arc::new(Int64Array::from(vec![Some(2), Some(4)])) as ArrayRef);

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", DataType::Int64, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Array(arr) => {
                assert!(
                    !is_any_value_data_type(arr.data_type()),
                    "concrete arithmetic should not return AnyValue struct"
                );
                let int_arr = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(int_arr.value(0), 4);
                assert_eq!(int_arr.value(1), 8);
            }
            _ => panic!("expected array result"),
        }
    }

    /// Scenario: concrete double + concrete double (no AnyValue)
    /// Guarantees: result is concrete float64
    #[test]
    fn test_concrete_double_plus_double() {
        let udf = AnyValArithFunc::new(Operator::Plus);
        let arg_fields: Vec<_> = vec![
            Field::new("arg", DataType::Float64, true).into(),
            Field::new("arg", DataType::Float64, true).into(),
        ];
        let left = ColumnarValue::Array(
            Arc::new(Float64Array::from(vec![Some(3.0), Some(2.5)])) as ArrayRef
        );
        let right = ColumnarValue::Array(
            Arc::new(Float64Array::from(vec![Some(2.0), Some(4.0)])) as ArrayRef
        );

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", DataType::Float64, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Array(arr) => {
                assert!(
                    !is_any_value_data_type(arr.data_type()),
                    "concrete arithmetic should not return AnyValue struct"
                );
                let double_arr = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                assert!((double_arr.value(0) - 5.0).abs() < 0.001);
                assert!((double_arr.value(1) - 6.5).abs() < 0.001);
            }
            _ => panic!("expected array result"),
        }
    }

    /// Scenario: concrete int64 + concrete double (no AnyValue) → promotes to double
    /// Guarantees: result is concrete float64
    #[test]
    fn test_concrete_int_plus_double() {
        let udf = AnyValArithFunc::new(Operator::Plus);
        let arg_fields: Vec<_> = vec![
            Field::new("arg", DataType::Int64, true).into(),
            Field::new("arg", DataType::Float64, true).into(),
        ];
        let left =
            ColumnarValue::Array(Arc::new(Int64Array::from(vec![Some(2), Some(10)])) as ArrayRef);
        let right = ColumnarValue::Array(
            Arc::new(Float64Array::from(vec![Some(3.0), Some(4.5)])) as ArrayRef
        );

        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows: 2,
            return_field: Arc::new(Field::new("result", DataType::Float64, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Array(arr) => {
                assert!(
                    !is_any_value_data_type(arr.data_type()),
                    "concrete arithmetic should not return AnyValue struct"
                );
                let double_arr = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                assert!((double_arr.value(0) - 5.0).abs() < 0.001);
                assert!((double_arr.value(1) - 14.5).abs() < 0.001);
            }
            _ => panic!("expected array result"),
        }
    }
}
