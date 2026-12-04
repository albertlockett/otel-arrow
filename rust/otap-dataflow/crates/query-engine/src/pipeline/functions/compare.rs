// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::common::exec_err;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, Volatility,
};
use datafusion::scalar::ScalarValue;

use crate::pipeline::filter::compare::compare;

/// Scalar UDF for invoking [`compare`].
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CompareFunc {
    operator: Operator,
    signature: Signature,
}

impl CompareFunc {
    pub fn new(operator: Operator) -> Self {
        Self {
            operator,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    /// return an [`Expr`] that invokes this function on the given args
    pub fn new_expr(left: Expr, operator: Operator, right: Expr) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(CompareFunc::new(
                operator,
            )))),
            vec![left, right],
        ))
    }
}

impl ScalarUDFImpl for CompareFunc {
    fn name(&self) -> &str {
        "compare"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return exec_err!(
                "invalid number of args. received {} expected 2",
                args.args.len()
            );
        }

        let result = compare(&args.args[0], self.operator, &args.args[1])
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;

        let all_args_scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        Ok(if all_args_scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
        } else {
            ColumnarValue::Array(Arc::new(result))
        })
    }

    fn documentation(&self) -> Option<&Documentation> {
        None
    }
}

#[cfg(test)]
mod test {
    use super::*;

    use arrow::datatypes::Field;
    use datafusion::common::config::ConfigOptions;
    use datafusion::{logical_expr::ColumnarValue, scalar::ScalarValue};

    fn invoke_compare_udf(
        left: ColumnarValue,
        operator: Operator,
        right: ColumnarValue,
        number_rows: usize,
    ) -> ColumnarValue {
        let udf = CompareFunc::new(operator);
        let arg_fields = vec![
            Field::new("col0", left.data_type(), true).into(),
            Field::new("col1", right.data_type(), true).into(),
        ];
        let args = ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields,
            number_rows,
            return_field: Field::new("result", DataType::Boolean, false).into(),
            config_options: Arc::new(ConfigOptions::default()),
        };

        udf.invoke_with_args(args).unwrap()
    }

    #[test]
    fn test_returns_scalar_when_all_args_scalar() {
        let l = ColumnarValue::Scalar(ScalarValue::Utf8(Some("a".into())));
        let r = ColumnarValue::Scalar(ScalarValue::Utf8(Some("a".into())));

        println!("aaaaaaa");
        let result = invoke_compare_udf(l, Operator::Eq, r, 1);
        assert!(matches!(
            result,
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))
        ));
    }
}
