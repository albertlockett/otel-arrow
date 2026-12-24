// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! A wrapper UDF that transparently partitions AnyValue struct columns by type,
//! calls the wrapped UDF on each partition, and reassembles results.
//!
//! This solves the problem where function arguments come from attributes whose
//! concrete type (string, int, double, bool, bytes) is determined at runtime
//! from the AnyValue type column, rather than being fixed at planning time.

use std::ops::Range;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, MutableArrayData,
    NullArray, RecordBatch, StringArray, StringViewArray, StructArray, UInt8Array, make_array,
};
use arrow::compute::cast as arrow_cast;
use arrow::datatypes::FieldRef;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{ReturnFieldArgs, ScalarFunctionArgs};
use datafusion::logical_expr::{ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::logical_expr_common::signature::Arity;
use datafusion::scalar::ScalarValue;
use otel_arrow_dfe_pdata::otap::transform::util::take_record_batch_ranges;
use otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType;
use otel_arrow_dfe_pdata::schema::consts;
use smallvec::SmallVec;
use smallvec::smallvec;

use crate::error::{Error, Result};

/// Type alias for a collection of row ranges used in partitioning.
type RowRanges = SmallVec<[Range<usize>; 1]>;

/// A UDF wrapper that partitions AnyValue struct columns by their actual type.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct AnyValueAwareFunc {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl AnyValueAwareFunc {
    pub fn new(inner: Arc<ScalarUDF>) -> Self {
        // Use Signature::any to accept any input types (including AnyValue structs).
        // The actual type checking happens at runtime in invoke_with_args.
        let num_args = Self::count_args_from_type_signature(&inner.signature().type_signature);
        Self {
            inner,
            signature: Signature::any(num_args, Volatility::Immutable),
        }
    }

    /// Count the number of arguments from the inner UDF's type signature.
    fn count_args_from_type_signature(type_sig: &TypeSignature) -> usize {
        match type_sig {
            TypeSignature::OneOf(variants) => {
                // Use the first variant to infer arg count
                variants
                    .first()
                    .and_then(|v| match v.arity() {
                        Arity::Fixed(n) => Some(n),
                        Arity::Variable => Some(1),
                    })
                    .unwrap_or(1)
            }
            _ => 1, // Default to 1 arg
        }
    }

    fn is_any_value_data_type(dt: &DataType) -> bool {
        if let DataType::Struct(fields) = dt {
            fields.iter().any(|f| f.name() == consts::ATTRIBUTE_TYPE)
        } else {
            false
        }
    }

    fn is_any_value_column(arg: &datafusion::logical_expr::ColumnarValue) -> bool {
        match arg {
            datafusion::logical_expr::ColumnarValue::Array(arr) => {
                Self::is_any_value_data_type(arr.data_type())
            }
            datafusion::logical_expr::ColumnarValue::Scalar(s) => {
                Self::is_any_value_data_type(&s.data_type())
            }
        }
    }

    fn compute_type_distribution(type_array: &UInt8Array) -> Result<AnyValueTypeDistribution> {
        if type_array.is_empty() {
            return Ok(AnyValueTypeDistribution::Uniform(AttributeValueType::Empty));
        }

        let first_byte = type_array.value(0);
        let first_type =
            AttributeValueType::try_from(first_byte).map_err(|_| Error::ExecutionError {
                cause: format!("invalid AnyValue type discriminant: {first_byte}"),
            })?;

        let all_same = type_array.values().iter().all(|&v| v == first_byte);
        if all_same {
            return Ok(AnyValueTypeDistribution::Uniform(first_type));
        }

        let mut groups: Vec<(AttributeValueType, RowRanges)> = Vec::new();
        let mut last_type: AttributeValueType = first_type;
        let mut last_range: Range<usize> = 0..0;

        for i in 0..type_array.len() {
            let type_byte = type_array.value(i);
            let type_val =
                AttributeValueType::try_from(type_byte).map_err(|_| Error::ExecutionError {
                    cause: format!("invalid AnyValue type discriminant: {type_byte}"),
                })?;

            if type_byte != first_byte && type_val != last_type {
                if last_range.start < last_range.end {
                    groups.push((last_type, smallvec![last_range]));
                }
                last_type = type_val;
                last_range = i..(i + 1);
            } else if type_val == last_type {
                last_range.end = i + 1;
            } else {
                if last_range.start < last_range.end {
                    groups.push((last_type, smallvec![last_range]));
                }
                last_type = type_val;
                last_range = i..(i + 1);
            }
        }

        if last_range.start < last_range.end {
            groups.push((last_type, smallvec![last_range]));
        }

        Ok(AnyValueTypeDistribution::Mixed(groups))
    }

    fn replace_any_value_with_concrete(
        batch: &RecordBatch,
        col_idx: usize,
        type_val: AttributeValueType,
    ) -> Result<RecordBatch> {
        let schema = batch.schema();
        let struct_field = schema.field(col_idx);
        let struct_col = batch.column(col_idx);

        let struct_arr = struct_col
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| Error::ExecutionError {
                cause: format!(
                    "expected AnyValue column '{}' to be a Struct, got {:?}",
                    struct_field.name(),
                    struct_col.data_type()
                ),
            })?;

        let concrete_col = if type_val == AttributeValueType::Empty {
            Arc::new(NullArray::new(batch.num_rows()))
        } else {
            let sub_col_name = any_value_type_to_column_name(type_val)?;
            let mut concrete_col: ArrayRef = struct_arr
                .column_by_name(sub_col_name)
                .ok_or_else(|| Error::ExecutionError {
                    cause: format!(
                        "AnyValue struct column '{}' is missing field '{}'",
                        struct_field.name(),
                        sub_col_name
                    ),
                })?
                .clone();
            // De-dictionary if the extracted field is dictionary-encoded
            concrete_col = de_dictionary_array(&concrete_col)?;
            concrete_col
        };

        let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len());
        let mut new_columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());

        for (i, field) in schema.fields().iter().enumerate() {
            if i == col_idx {
                let concrete_field =
                    Field::new(struct_field.name(), concrete_col.data_type().clone(), true);
                new_fields.push(Arc::new(concrete_field));
                new_columns.push(concrete_col.clone());
            } else {
                new_fields.push(field.clone());
                new_columns.push(batch.column(i).clone());
            }
        }

        Ok(RecordBatch::try_new(
            Arc::new(Schema::new(new_fields)),
            new_columns,
        )?)
    }

    fn partition_batch(
        batch: &RecordBatch,
        any_value_col_indices: &[usize],
    ) -> Result<Vec<PartitionedBatch>> {
        if any_value_col_indices.is_empty() {
            return Ok(vec![PartitionedBatch {
                batch: batch.clone(),
                original_row_ranges: smallvec![0..batch.num_rows()],
            }]);
        }

        let mut current_partitions = vec![PartitionedBatch {
            batch: batch.clone(),
            original_row_ranges: smallvec![0..batch.num_rows()],
        }];

        for &col_idx in any_value_col_indices {
            let mut next_partitions = Vec::new();

            for partition in current_partitions {
                if partition.batch.num_rows() == 0 {
                    next_partitions.push(partition);
                    continue;
                }

                let type_array = Self::extract_type_column(partition.batch.column(col_idx))?;
                let distribution = Self::compute_type_distribution(&type_array)?;

                match distribution {
                    AnyValueTypeDistribution::Uniform(type_val) => {
                        let updated = Self::replace_any_value_with_concrete(
                            &partition.batch,
                            col_idx,
                            type_val,
                        )?;
                        next_partitions.push(PartitionedBatch {
                            batch: updated,
                            original_row_ranges: partition.original_row_ranges,
                        });
                    }
                    AnyValueTypeDistribution::Mixed(type_groups) => {
                        for (type_val, local_ranges) in type_groups {
                            let sub_batch = slice_batch_by_ranges(&partition.batch, &local_ranges)?;
                            let concrete = Self::replace_any_value_with_concrete(
                                &sub_batch, col_idx, type_val,
                            )?;
                            let original_ranges = map_local_ranges_to_original(
                                &partition.original_row_ranges,
                                &local_ranges,
                            );
                            next_partitions.push(PartitionedBatch {
                                batch: concrete,
                                original_row_ranges: original_ranges,
                            });
                        }
                    }
                }
            }

            current_partitions = next_partitions;
        }

        Ok(current_partitions)
    }

    /// Wrap a ScalarValue into a single-element AnyValue struct array.
    pub fn wrap_scalar_as_any_value(value: &ScalarValue) -> Result<ArrayRef> {
        let data_type = resolve_scalar_data_type(value);
        let (type_val, field_name) = arrow_type_to_any_value_type(&data_type)?;

        let type_val_byte = if value.is_null() {
            AttributeValueType::Empty as u8
        } else {
            type_val as u8
        };
        let type_arr: ArrayRef = Arc::new(UInt8Array::from(vec![type_val_byte]));

        let mut fields = vec![Arc::new(Field::new(
            consts::ATTRIBUTE_TYPE,
            DataType::UInt8,
            false,
        ))];
        let mut columns = vec![type_arr];

        if let Some(field_name) = field_name {
            let value_array = scalar_to_array(value, &data_type)?;
            fields.push(Arc::new(Field::new(field_name, data_type.clone(), true)));
            columns.push(value_array);
        }

        let struct_arr = StructArray::try_new(fields.into(), columns, None)?;
        Ok(Arc::new(struct_arr))
    }

    fn extract_type_column(column: &ArrayRef) -> Result<UInt8Array> {
        let struct_arr = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| Error::ExecutionError {
                cause: "expected AnyValue struct column".into(),
            })?;
        let type_col = struct_arr
            .column_by_name(consts::ATTRIBUTE_TYPE)
            .ok_or_else(|| Error::ExecutionError {
                cause: "AnyValue struct missing type column".into(),
            })?;
        let type_array = type_col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| Error::ExecutionError {
                cause: "type column must be UInt8".into(),
            })?;
        Ok(type_array.clone())
    }
}

fn map_local_ranges_to_original(
    partition_ranges: &RowRanges,
    local_ranges: &RowRanges,
) -> RowRanges {
    if partition_ranges.len() == 1 {
        let offset = partition_ranges[0].start;
        return local_ranges
            .iter()
            .map(|r| (r.start + offset)..(r.end + offset))
            .collect();
    }

    let mut cumulative_lens: SmallVec<[usize; 3]> = smallvec![0];
    for range in partition_ranges {
        cumulative_lens.push(cumulative_lens.last().unwrap() + range.len());
    }

    let mut result = RowRanges::new();

    for local_range in local_ranges {
        let mut part_idx = cumulative_lens
            .partition_point(|&cum| cum <= local_range.start)
            .saturating_sub(1);

        let mut local_pos = local_range.start;
        while local_pos < local_range.end {
            let offset_in_part = local_pos - cumulative_lens[part_idx];
            let part_range = &partition_ranges[part_idx];
            let remaining_in_part = part_range.len() - offset_in_part;
            let remaining_in_local = local_range.end - local_pos;
            let chunk_len = remaining_in_part.min(remaining_in_local);

            let orig_start = part_range.start + offset_in_part;
            let orig_end = orig_start + chunk_len;

            if let Some(last) = result.last_mut() {
                if last.end == orig_start {
                    last.end = orig_end;
                } else {
                    result.push(orig_start..orig_end);
                }
            } else {
                result.push(orig_start..orig_end);
            }

            local_pos += chunk_len;
            if chunk_len == remaining_in_part {
                part_idx += 1;
            }
        }
    }

    result
}

fn slice_batch_by_ranges(batch: &RecordBatch, ranges: &RowRanges) -> Result<RecordBatch> {
    if ranges.len() == 1 {
        let range = &ranges[0];
        return Ok(batch.slice(range.start, range.end - range.start));
    }

    Ok(take_record_batch_ranges(batch, ranges.as_slice())?)
}

/// De-dictionary a dictionary-encoded array, or pass it through unchanged if not
/// dictionary-encoded. This enables AnyValueAwareFunc to work with dictionary-encoded
/// attribute columns (which is common in OTAP data).
fn de_dictionary_array(arr: &ArrayRef) -> Result<ArrayRef> {
    match arr.data_type() {
        DataType::Dictionary(_, inner) => {
            let target_type = inner.as_ref().clone();
            Ok(
                arrow_cast(arr, &target_type).map_err(|e| Error::ExecutionError {
                    cause: format!("de_dictionary cast failed: {e}"),
                })?,
            )
        }
        _ => Ok(Arc::clone(arr)),
    }
}

fn arrow_type_to_any_value_type(
    data_type: &DataType,
) -> Result<(AttributeValueType, Option<&'static str>)> {
    match data_type {
        DataType::Utf8 => Ok((AttributeValueType::Str, Some(consts::ATTRIBUTE_STR))),
        DataType::Int64 => Ok((AttributeValueType::Int, Some(consts::ATTRIBUTE_INT))),
        DataType::Binary => Ok((AttributeValueType::Bytes, Some(consts::ATTRIBUTE_BYTES))),
        DataType::Boolean => Ok((AttributeValueType::Bool, Some(consts::ATTRIBUTE_BOOL))),
        DataType::Float64 => Ok((AttributeValueType::Double, Some(consts::ATTRIBUTE_DOUBLE))),
        DataType::Null => Ok((AttributeValueType::Empty, None)),
        DataType::Dictionary(_, v) => arrow_type_to_any_value_type(v.as_ref()),
        other => Err(Error::ExecutionError {
            cause: format!("cannot map Arrow type {:?} to an AnyValue field", other),
        }),
    }
}

fn any_value_type_to_column_name(type_val: AttributeValueType) -> Result<&'static str> {
    match type_val {
        AttributeValueType::Str => Ok(consts::ATTRIBUTE_STR),
        AttributeValueType::Int => Ok(consts::ATTRIBUTE_INT),
        AttributeValueType::Double => Ok(consts::ATTRIBUTE_DOUBLE),
        AttributeValueType::Bool => Ok(consts::ATTRIBUTE_BOOL),
        AttributeValueType::Bytes => Ok(consts::ATTRIBUTE_BYTES),
        AttributeValueType::Empty => Err(Error::ExecutionError {
            cause: "cannot resolve a concrete column for AnyValue type Empty".into(),
        }),
        AttributeValueType::Map | AttributeValueType::Slice => Err(Error::NotYetSupportedError {
            message:
                "expression evaluation on non-scalar AnyValue types (Map/Slice) not yet supported"
                    .into(),
        }),
    }
}

fn resolve_scalar_data_type(value: &ScalarValue) -> DataType {
    match value {
        ScalarValue::Dictionary(_, v) => v.data_type().clone(),
        _ => value.data_type(),
    }
}

fn scalar_to_array(value: &ScalarValue, data_type: &DataType) -> Result<ArrayRef> {
    let arr = value.to_array()?;
    if arr.len() == 1 {
        return Ok(arr);
    }
    Ok(arr.slice(0, 1))
}

struct PartitionedBatch {
    batch: RecordBatch,
    original_row_ranges: RowRanges,
}

enum AnyValueTypeDistribution {
    Uniform(AttributeValueType),
    Mixed(Vec<(AttributeValueType, RowRanges)>),
}

fn reassemble_array_results(
    partitions: &[(ArrayRef, RowRanges)],
    total_rows: usize,
) -> Result<ArrayRef> {
    if partitions.is_empty() {
        return Ok(Arc::new(NullArray::new(total_rows)));
    }

    if partitions.len() == 1 && partitions[0].1.len() == 1 {
        let range = &partitions[0].1[0];
        if range.start == 0 && range.end == total_rows {
            return Ok(Arc::clone(&partitions[0].0));
        }
    }

    // Sort partitions by their original row start position to ensure
    // correct output ordering.
    let mut sorted_indices: Vec<usize> = (0..partitions.len()).collect();
    sorted_indices.sort_by_key(|&i| partitions[i].1.first().map_or(usize::MAX, |r| r.start));

    // Check that all partitions have the same data type
    if let Some(first_arr) = partitions.first() {
        let data_type = first_arr.0.data_type();
        for arr in partitions.iter().skip(1).map(|(a, _)| a) {
            if arr.data_type() != data_type {
                return Err(Error::ExecutionError {
                    cause: format!(
                        "incompatible result types in partitions: {:?} vs {:?}",
                        data_type,
                        arr.data_type()
                    ),
                });
            }
        }
    }

    // Build a combined array using MutableArrayData with contiguous source ranges.
    // All source arrays have the same type, so this works.
    let source_data: Vec<arrow::array::ArrayData> = sorted_indices
        .iter()
        .map(|&idx| partitions[idx].0.as_ref().to_data())
        .collect();
    let source_data_refs: Vec<&arrow::array::ArrayData> = source_data.iter().collect();

    let total_len: usize = partitions.iter().map(|(arr, _)| arr.len()).sum();
    let mut mutable = MutableArrayData::new(source_data_refs, true, total_len);

    for (src_idx, &orig_idx) in sorted_indices.iter().enumerate() {
        mutable
            .try_extend(src_idx, 0, partitions[orig_idx].0.len())
            .map_err(|e| Error::ExecutionError {
                cause: format!("MutableArrayData extend failed: {e}"),
            })?;
    }

    Ok(make_array(mutable.freeze()))
}

impl ScalarUDFImpl for AnyValueAwareFunc {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        let concrete_arg_types: Vec<DataType> = arg_types
            .iter()
            .map(|dt| {
                if Self::is_any_value_data_type(dt) {
                    // Use Binary as a safe default for AnyValue inputs — hash functions
                    // (sha256, sha512, md5, xxh128) return Binary for both string and
                    // binary inputs. For non-hash functions, the inner UDF's
                    // return_type will be called with Utf8 which may or may not work;
                    // the key is that return_field_from_args will give the right answer.
                    DataType::Binary
                } else {
                    dt.clone()
                }
            })
            .collect();
        self.inner.return_type(&concrete_arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> DfResult<FieldRef> {
        // Resolve concrete types from AnyValue struct fields, then delegate to
        // the inner UDF to compute the return type.
        let concrete_arg_fields: Vec<Arc<Field>> = args
            .arg_fields
            .iter()
            .map(|field| {
                let arg_data_type = field.data_type();
                if Self::is_any_value_data_type(arg_data_type) {
                    if let DataType::Struct(struct_fields) = arg_data_type {
                        // Try bytes field first, then str, as most universal options
                        if let Some((_, bytes_field)) = struct_fields.find(consts::ATTRIBUTE_BYTES)
                        {
                            return Ok(Arc::clone(bytes_field));
                        }
                        if let Some((_, str_field)) = struct_fields.find(consts::ATTRIBUTE_STR) {
                            return Ok(Arc::clone(str_field));
                        }
                    }
                    // If we can't resolve, return a Utf8 field as fallback
                    Ok(Arc::new(Field::new(
                        field.name().as_str(),
                        DataType::Utf8,
                        field.is_nullable(),
                    )))
                } else {
                    Ok(Arc::clone(field))
                }
            })
            .collect::<DfResult<Vec<Arc<Field>>>>()?;

        // Call the inner UDF's return_type with the concrete data types
        let concrete_types: Vec<DataType> = concrete_arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let ret_type = self.inner.return_type(&concrete_types)?;

        // Reconstruct the field with the correct return type
        let output_name = concrete_arg_fields
            .first()
            .map(|f| f.name().as_str())
            .unwrap_or("result");
        Ok(Arc::new(Field::new(output_name, ret_type, true)))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> DfResult<datafusion::logical_expr::ColumnarValue> {
        // Run the main logic, then convert errors at the boundary
        match Self::invoke_inner(self, args) {
            Ok(result) => result,
            Err(e) => Err(datafusion::error::DataFusionError::External(Box::new(e))),
        }
    }
}

impl AnyValueAwareFunc {
    fn invoke_inner(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<DfResult<datafusion::logical_expr::ColumnarValue>> {
        let any_value_indices: Vec<usize> = (0..args.args.len())
            .filter(|&i| Self::is_any_value_column(&args.args[i]))
            .collect();

        if any_value_indices.is_empty() {
            return Ok(self.inner.invoke_with_args(args));
        }

        let num_rows = args
            .args
            .iter()
            .filter_map(|arg| match arg {
                datafusion::logical_expr::ColumnarValue::Array(arr) => Some(arr.len()),
                datafusion::logical_expr::ColumnarValue::Scalar(_) => Some(1),
            })
            .max()
            .unwrap_or(0);

        let fields: Vec<Field> = (0..args.args.len())
            .map(|i| {
                let dt = match &args.args[i] {
                    datafusion::logical_expr::ColumnarValue::Array(arr) => arr.data_type().clone(),
                    datafusion::logical_expr::ColumnarValue::Scalar(s) => s.data_type(),
                };
                Field::new(format!("arg_{i}"), dt, true)
            })
            .collect();

        let mut columns: Vec<ArrayRef> = Vec::with_capacity(args.args.len());
        for (i, arg) in args.args.iter().enumerate() {
            let col = match arg {
                datafusion::logical_expr::ColumnarValue::Array(arr) => {
                    // De-dictionary if needed (common for dictionary-encoded attribute cols)
                    de_dictionary_array(arr)?
                }
                datafusion::logical_expr::ColumnarValue::Scalar(s) => {
                    if Self::is_any_value_data_type(&s.data_type()) {
                        // Scalar is already an AnyValue struct - just convert to array
                        s.to_array().map_err(|e| Error::ExecutionError {
                            cause: format!("scalar to array failed: {e}"),
                        })?
                    } else {
                        let arr =
                            s.to_array_of_size(num_rows)
                                .map_err(|e| Error::ExecutionError {
                                    cause: format!("to_array_of_size failed: {e}"),
                                })?;
                        arr
                    }
                }
            };
            columns.push(col);
        }

        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(schema, columns).map_err(|e| Error::ExecutionError {
            cause: format!("RecordBatch creation failed: {e}"),
        })?;

        let partitions = Self::partition_batch(&batch, &any_value_indices)?;

        let mut result_parts: Vec<(ArrayRef, RowRanges)> = Vec::with_capacity(partitions.len());

        for partition in partitions {
            // Determine concrete data types for each argument column in this partition
            let concrete_arg_fields: Vec<Arc<Field>> = (0..args.args.len())
                .map(|i| {
                    let field_name = format!("arg_{i}");
                    if let Some(col) = partition.batch.column_by_name(&field_name) {
                        Arc::new(Field::new(
                            field_name.as_str(),
                            col.data_type().clone(),
                            true,
                        ))
                    } else {
                        // Column not found (shouldn't happen); use type from original args
                        let orig_type = match &args.args[i] {
                            datafusion::logical_expr::ColumnarValue::Array(arr) => {
                                arr.data_type().clone()
                            }
                            datafusion::logical_expr::ColumnarValue::Scalar(s) => s.data_type(),
                        };
                        Arc::new(Field::new(field_name.as_str(), orig_type, true))
                    }
                })
                .collect();

            // Compute the correct return type from the inner UDF using concrete types
            let concrete_arg_types: Vec<DataType> = concrete_arg_fields
                .iter()
                .map(|f| f.data_type().clone())
                .collect();
            let return_type = self
                .inner
                .return_type(&concrete_arg_types)
                .unwrap_or(DataType::Binary);
            let return_field = Arc::new(Field::new("", return_type, true));

            let inner_args: Vec<datafusion::logical_expr::ColumnarValue> = (0..args.args.len())
                .map(|i| {
                    let field_name = format!("arg_{i}");
                    if let Some(col) = partition.batch.column_by_name(&field_name) {
                        datafusion::logical_expr::ColumnarValue::Array(Arc::clone(col))
                    } else {
                        let total_partition_rows: usize = partition
                            .original_row_ranges
                            .iter()
                            .map(|r| r.end - r.start)
                            .sum();
                        datafusion::logical_expr::ColumnarValue::Array(Arc::new(NullArray::new(
                            total_partition_rows,
                        )))
                    }
                })
                .collect();

            let inner_input = ScalarFunctionArgs {
                args: inner_args,
                number_rows: partition.batch.num_rows(),
                arg_fields: concrete_arg_fields,
                return_field,
                config_options: Arc::new(ConfigOptions::default()),
            };

            let result =
                self.inner
                    .invoke_with_args(inner_input)
                    .map_err(|e| Error::ExecutionError {
                        cause: format!("inner UDF invocation failed: {e}"),
                    })?;

            let result_arr = match result {
                datafusion::logical_expr::ColumnarValue::Array(arr) => arr,
                datafusion::logical_expr::ColumnarValue::Scalar(s) => {
                    s.to_array().map_err(|e| Error::ExecutionError {
                        cause: format!("scalar to array failed: {e}"),
                    })?
                }
            };

            let total_partition_rows: usize = partition
                .original_row_ranges
                .iter()
                .map(|r| r.end - r.start)
                .sum();
            let result_arr = if result_arr.len() == 1 && total_partition_rows > 1 {
                let data = result_arr.to_data();
                let mut new_data = MutableArrayData::new(vec![&data], false, total_partition_rows);
                for _ in 0..total_partition_rows {
                    new_data
                        .try_extend(0, 0, 1)
                        .map_err(|e| Error::ExecutionError {
                            cause: format!("extend scalar failed: {e}"),
                        })?;
                }
                make_array(new_data.freeze())
            } else {
                result_arr
            };

            result_parts.push((result_arr, partition.original_row_ranges));
        }

        let reassembled = reassemble_array_results(&result_parts, num_rows)?;

        // If the original input was a scalar and result has 1 row, return as scalar
        let was_scalar = args
            .args
            .iter()
            .any(|arg| matches!(arg, datafusion::logical_expr::ColumnarValue::Scalar(_)));
        if was_scalar && reassembled.len() == 1 && num_rows == 1 {
            let result_scalar = ScalarValue::try_from_array(&reassembled, 0).map_err(|e| {
                Error::ExecutionError {
                    cause: format!("scalar conversion failed: {e}"),
                }
            })?;
            return Ok(Ok(datafusion::logical_expr::ColumnarValue::Scalar(
                result_scalar,
            )));
        }

        Ok(Ok(datafusion::logical_expr::ColumnarValue::Array(
            reassembled,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::RecordBatch;
    use arrow::datatypes::Schema;
    use datafusion::functions::crypto::md5;
    use datafusion::logical_expr::ColumnarValue;
    use otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType;

    fn make_any_value_array(values: &[(AttributeValueType, Option<Vec<u8>>)]) -> Result<ArrayRef> {
        let type_arr: UInt8Array = values.iter().map(|(vt, _)| *vt as u8).collect();

        let num_rows = values.len();

        let mut str_col: Option<Vec<Option<String>>> = None;
        let mut int_col: Option<Vec<Option<i64>>> = None;
        let mut double_col: Option<Vec<Option<f64>>> = None;
        let mut bool_col: Option<Vec<Option<bool>>> = None;
        let mut bytes_col: Option<Vec<Option<Vec<u8>>>> = None;

        for (vt, _) in values {
            match vt {
                AttributeValueType::Str => {
                    if str_col.is_none() {
                        str_col = Some(vec![None; num_rows]);
                    }
                }
                AttributeValueType::Int => {
                    if int_col.is_none() {
                        int_col = Some(vec![None; num_rows]);
                    }
                }
                AttributeValueType::Double => {
                    if double_col.is_none() {
                        double_col = Some(vec![None; num_rows]);
                    }
                }
                AttributeValueType::Bool => {
                    if bool_col.is_none() {
                        bool_col = Some(vec![None; num_rows]);
                    }
                }
                AttributeValueType::Bytes => {
                    if bytes_col.is_none() {
                        bytes_col = Some(vec![None; num_rows]);
                    }
                }
                _ => {}
            }
        }

        for (row_idx, (vt, data)) in values.iter().enumerate() {
            match vt {
                AttributeValueType::Str => {
                    if let Some(col) = str_col.as_mut() {
                        if let Some(data) = data {
                            col[row_idx] = Some(String::from_utf8_lossy(data).to_string());
                        }
                    }
                }
                AttributeValueType::Int => {
                    if let Some(col) = int_col.as_mut() {
                        if let Some(data) = data {
                            if data.len() >= 8 {
                                col[row_idx] =
                                    Some(i64::from_be_bytes(data[0..8].try_into().unwrap()));
                            }
                        }
                    }
                }
                AttributeValueType::Double => {
                    if let Some(col) = double_col.as_mut() {
                        if let Some(data) = data {
                            if data.len() >= 8 {
                                col[row_idx] =
                                    Some(f64::from_be_bytes(data[0..8].try_into().unwrap()));
                            }
                        }
                    }
                }
                AttributeValueType::Bool => {
                    if let Some(col) = bool_col.as_mut() {
                        if let Some(data) = data {
                            col[row_idx] = if data.is_empty() {
                                None
                            } else {
                                Some(data[0] != 0)
                            };
                        }
                    }
                }
                AttributeValueType::Bytes => {
                    if let Some(col) = bytes_col.as_mut() {
                        if let Some(data) = data {
                            col[row_idx] = Some(data.clone());
                        }
                    }
                }
                _ => {}
            }
        }

        let mut fields = vec![Field::new(consts::ATTRIBUTE_TYPE, DataType::UInt8, false)];
        let mut columns: Vec<ArrayRef> = vec![Arc::new(type_arr)];

        if let Some(col) = str_col {
            let arr = StringArray::from(col);
            fields.push(Field::new(consts::ATTRIBUTE_STR, DataType::Utf8, true));
            columns.push(Arc::new(arr));
        }
        if let Some(col) = int_col {
            let arr = Int64Array::from(col);
            fields.push(Field::new(consts::ATTRIBUTE_INT, DataType::Int64, true));
            columns.push(Arc::new(arr));
        }
        if let Some(col) = double_col {
            let arr = Float64Array::from(col);
            fields.push(Field::new(
                consts::ATTRIBUTE_DOUBLE,
                DataType::Float64,
                true,
            ));
            columns.push(Arc::new(arr));
        }
        if let Some(col) = bool_col {
            let arr = BooleanArray::from(col);
            fields.push(Field::new(consts::ATTRIBUTE_BOOL, DataType::Boolean, true));
            columns.push(Arc::new(arr));
        }
        if let Some(col) = bytes_col {
            let arr: BinaryArray = col.into_iter().map(|x| x.map(|v| v.to_vec())).collect();
            fields.push(Field::new(consts::ATTRIBUTE_BYTES, DataType::Binary, true));
            columns.push(Arc::new(arr));
        }

        let struct_arr = StructArray::try_new(fields.into(), columns, None)?;
        Ok(Arc::new(struct_arr))
    }

    /// Helper to extract string values from either Utf8View or Utf8 arrays.
    fn extract_md5_results(result_arr: &ArrayRef) -> Vec<String> {
        use arrow::array::StringViewArray;
        if let Some(view_arr) = result_arr.as_any().downcast_ref::<StringViewArray>() {
            (0..view_arr.len())
                .map(|i| view_arr.value(i).to_string())
                .collect()
        } else if let Some(str_arr) = result_arr.as_any().downcast_ref::<StringArray>() {
            (0..str_arr.len())
                .map(|i| str_arr.value(i).to_string())
                .collect()
        } else {
            panic!(
                "expected Utf8View or Utf8 result, got {:?}",
                result_arr.data_type()
            );
        }
    }

    #[tokio::test]
    async fn test_anyval_aware_md5_string() -> Result<()> {
        let inner = md5();

        let values: Vec<(AttributeValueType, Option<Vec<u8>>)> = vec![
            (AttributeValueType::Str, Some(b"hello".to_vec())),
            (AttributeValueType::Str, Some(b"world".to_vec())),
            (AttributeValueType::Str, Some(b"foo".to_vec())),
        ];
        let anyvalue_arr = make_any_value_array(&values)?;

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                anyvalue_arr.data_type().clone(),
                true,
            )])),
            vec![anyvalue_arr],
        )?;

        let args = vec![ColumnarValue::Array(batch.column(0).clone())];
        let func_args = ScalarFunctionArgs {
            args,
            number_rows: batch.num_rows(),
            arg_fields: Vec::new(),
            return_field: Arc::new(Field::new("", DataType::Utf8View, true)),
            config_options: Arc::new(ConfigOptions::default()),
        };

        let wrapper = AnyValueAwareFunc::new(Arc::clone(&inner));
        let result = wrapper.invoke_with_args(func_args)?;

        let ColumnarValue::Array(result_arr) = result else {
            panic!("expected array result");
        };

        assert_eq!(result_arr.len(), 3);
        let results = extract_md5_results(&result_arr);
        assert_eq!(results[0], "5d41402abc4b2a76b9719d911017c592");
        assert_eq!(results[1], "7d793037a0760186574b0282f2f435e7");
        assert_eq!(results[2], "acbd18db4cc2f85cedef654fccc4a4d8");

        Ok(())
    }

    #[tokio::test]
    async fn test_anyval_aware_md5_bytes() -> Result<()> {
        let inner = md5();

        let values: Vec<(AttributeValueType, Option<Vec<u8>>)> = vec![
            (AttributeValueType::Bytes, Some(b"hello".to_vec())),
            (AttributeValueType::Bytes, Some(b"world".to_vec())),
            (AttributeValueType::Bytes, Some(b"418".to_vec())),
        ];
        let anyvalue_arr = make_any_value_array(&values)?;

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                anyvalue_arr.data_type().clone(),
                true,
            )])),
            vec![anyvalue_arr],
        )?;

        let args = vec![ColumnarValue::Array(batch.column(0).clone())];
        let func_args = ScalarFunctionArgs {
            args,
            number_rows: batch.num_rows(),
            arg_fields: Vec::new(),
            return_field: Arc::new(Field::new("", DataType::Utf8View, true)),
            config_options: Arc::new(ConfigOptions::default()),
        };

        let wrapper = AnyValueAwareFunc::new(Arc::clone(&inner));
        let result = wrapper.invoke_with_args(func_args)?;

        let ColumnarValue::Array(result_arr) = result else {
            panic!("expected array result");
        };

        assert_eq!(result_arr.len(), 3);
        let results = extract_md5_results(&result_arr);
        assert_eq!(results[0], "5d41402abc4b2a76b9719d911017c592");
        assert_eq!(results[1], "7d793037a0760186574b0282f2f435e7");
        assert_eq!(results[2], "d1f255a373a3cef72e03aa9d980c7eca");

        Ok(())
    }

    #[tokio::test]
    async fn test_anyval_aware_md5_mixed_types() -> Result<()> {
        let inner = md5();

        let values: Vec<(AttributeValueType, Option<Vec<u8>>)> = vec![
            (AttributeValueType::Str, Some(b"hello".to_vec())),
            (AttributeValueType::Bytes, Some(b"418".to_vec())),
            (AttributeValueType::Str, Some(b"world".to_vec())),
            (AttributeValueType::Bytes, Some(b"test".to_vec())),
        ];
        let anyvalue_arr = make_any_value_array(&values)?;

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                anyvalue_arr.data_type().clone(),
                true,
            )])),
            vec![anyvalue_arr],
        )?;

        let args = vec![ColumnarValue::Array(batch.column(0).clone())];
        let func_args = ScalarFunctionArgs {
            args,
            number_rows: batch.num_rows(),
            arg_fields: Vec::new(),
            return_field: Arc::new(Field::new("", DataType::Utf8View, true)),
            config_options: Arc::new(ConfigOptions::default()),
        };

        let wrapper = AnyValueAwareFunc::new(Arc::clone(&inner));
        let result = wrapper.invoke_with_args(func_args)?;

        let ColumnarValue::Array(result_arr) = result else {
            panic!("expected array result");
        };

        assert_eq!(result_arr.len(), 4);
        let results = extract_md5_results(&result_arr);
        assert_eq!(results[0], "5d41402abc4b2a76b9719d911017c592");
        assert_eq!(results[1], "d1f255a373a3cef72e03aa9d980c7eca");
        assert_eq!(results[2], "7d793037a0760186574b0282f2f435e7");
        assert_eq!(results[3], "098f6bcd4621d373cade4e832627b4f6");

        Ok(())
    }

    #[tokio::test]
    async fn test_anyval_aware_passthrough() -> Result<()> {
        let inner = md5();

        let args = vec![ColumnarValue::Array(Arc::new(StringArray::from(vec![
            "hello", "world",
        ])))];
        let func_args = ScalarFunctionArgs {
            args,
            number_rows: 2,
            arg_fields: Vec::new(),
            return_field: Arc::new(Field::new("", DataType::Utf8View, true)),
            config_options: Arc::new(ConfigOptions::default()),
        };

        let wrapper = AnyValueAwareFunc::new(Arc::clone(&inner));
        let result = wrapper.invoke_with_args(func_args)?;

        let ColumnarValue::Array(result_arr) = result else {
            panic!("expected array result");
        };

        assert_eq!(result_arr.len(), 2);
        let results = extract_md5_results(&result_arr);
        assert_eq!(results[0], "5d41402abc4b2a76b9719d911017c592");
        assert_eq!(results[1], "7d793037a0760186574b0282f2f435e7");

        Ok(())
    }

    #[tokio::test]
    async fn test_anyval_aware_scalar() -> Result<()> {
        let inner = md5();

        let scalar_arr: ArrayRef = AnyValueAwareFunc::wrap_scalar_as_any_value(
            &ScalarValue::Utf8(Some("hello".to_string())),
        )?;
        let scalar = ScalarValue::try_from_array(&scalar_arr, 0)?;

        let args = vec![ColumnarValue::Scalar(scalar)];
        let func_args = ScalarFunctionArgs {
            args,
            number_rows: 1,
            arg_fields: Vec::new(),
            return_field: Arc::new(Field::new("", DataType::Utf8View, true)),
            config_options: Arc::new(ConfigOptions::default()),
        };

        let wrapper = AnyValueAwareFunc::new(Arc::clone(&inner));
        let result = wrapper.invoke_with_args(func_args)?;

        let ColumnarValue::Scalar(result_scalar) = result else {
            panic!("expected scalar result");
        };

        assert_eq!(
            result_scalar,
            ScalarValue::Utf8View(Some("5d41402abc4b2a76b9719d911017c592".to_string()))
        );

        Ok(())
    }
}
