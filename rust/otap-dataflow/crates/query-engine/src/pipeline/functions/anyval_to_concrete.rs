// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::AsArray;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::exec_err;
use datafusion::error::Result;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType;
use otel_arrow_dfe_pdata::schema::consts;

use crate::pipeline::project::anyval::is_any_value_data_type;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct AnyValToConcreteFunc {
    target: AttributeValueType,
    signature: Signature,
}

pub fn any_val_to_concrete(inner: Expr, target: AttributeValueType) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(
            AnyValToConcreteFunc::new(AttributeValueType::Str),
        ))),
        vec![inner],
    ))
}

impl AnyValToConcreteFunc {
    pub fn new(target: AttributeValueType) -> Self {
        Self {
            target,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for AnyValToConcreteFunc {
    fn name(&self) -> &str {
        "anyval_to_concrete"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        exec_err!("expected call to return_field_from_args by runtime")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let arg_field = &args.arg_fields[0];
        let arg_data_type = arg_field.data_type();
        let DataType::Struct(struct_fields) = arg_data_type else {
            // just pass through b/c it's not an anyvalu field
            return Ok(Arc::clone(arg_field));
        };

        let values_col = match self.target {
            AttributeValueType::Bytes => struct_fields.find(consts::ATTRIBUTE_BYTES),
            AttributeValueType::Bool => struct_fields.find(consts::ATTRIBUTE_BOOL),
            AttributeValueType::Int => struct_fields.find(consts::ATTRIBUTE_INT),
            AttributeValueType::Double => struct_fields.find(consts::ATTRIBUTE_DOUBLE),
            AttributeValueType::Str => struct_fields.find(consts::ATTRIBUTE_STR),
            AttributeValueType::Empty | AttributeValueType::Map | AttributeValueType::Slice => {
                todo!()
            }
        };

        if let Some((_, field)) = values_col {
            Ok(Arc::clone(field))
        } else {
            let (name, dt) = match self.target {
                AttributeValueType::Bytes => (consts::ATTRIBUTE_BYTES, DataType::Binary),
                AttributeValueType::Bool => (consts::ATTRIBUTE_BOOL, DataType::Boolean),
                AttributeValueType::Int => (consts::ATTRIBUTE_INT, DataType::Int64),
                AttributeValueType::Double => (consts::ATTRIBUTE_DOUBLE, DataType::Float64),
                AttributeValueType::Str => (consts::ATTRIBUTE_STR, DataType::Utf8),
                _ => {
                    todo!()
                }
            };

            Ok(Arc::new(Field::new(name, dt, true)))
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(arg) = args.args.into_iter().next() else {
            todo!()
        };

        let arg_data_type = arg.data_type();
        if !is_any_value_data_type(&arg_data_type) {
            // just pass through because it's not an anyvalue field
            return Ok(arg);
        }

        match arg {
            ColumnarValue::Array(arr) => {
                let struct_arr = arr.as_struct();
                let values_col = match self.target {
                    AttributeValueType::Bytes => struct_arr.column_by_name(consts::ATTRIBUTE_BYTES),
                    AttributeValueType::Bool => struct_arr.column_by_name(consts::ATTRIBUTE_BOOL),
                    AttributeValueType::Int => struct_arr.column_by_name(consts::ATTRIBUTE_INT),
                    AttributeValueType::Double => {
                        struct_arr.column_by_name(consts::ATTRIBUTE_DOUBLE)
                    }
                    AttributeValueType::Str => struct_arr.column_by_name(consts::ATTRIBUTE_STR),
                    _ => {
                        todo!()
                    }
                };

                if let Some(values_col) = values_col {
                    return Ok(ColumnarValue::Array(values_col.clone()));
                }
            }

            ColumnarValue::Scalar(scalar) => {
                todo!()
            }
        }

        todo!()
    }
}
