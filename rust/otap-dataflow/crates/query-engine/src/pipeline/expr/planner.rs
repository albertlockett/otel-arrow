// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Planner that converts AST expressions (`ScalarExpression` and `LogicalExpression`)
//! into `ScopedExpr` execution trees.

use std::borrow::Cow;
use std::str::FromStr;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::functions::core::coalesce::CoalesceFunc;
use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion::functions::string::{concat, concat_ws, replace};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{BinaryExpr, Case, Expr, Operator, ScalarUDF, col, lit, not};
use datafusion::logical_expr::{ScalarUDFImpl, cast};
use datafusion::scalar::ScalarValue;
use otel_arrow_contrib_data_engine_expressions::{
    BinaryMathematicalScalarExpression, BooleanValue, CaptureTextScalarExpression,
    CoalesceScalarExpression, CollectionScalarExpression, CombineScalarExpression,
    ConvertScalarExpression, DateTimeValue, DoubleValue, Expression, IntegerValue,
    InvokeFunctionArgument, InvokeFunctionScalarExpression, JoinTextScalarExpression,
    LogicalExpression, MathScalarExpression, PipelineFunction, PipelineFunctionImplementation,
    ReplaceTextScalarExpression, ScalarExpression, StaticScalarExpression, StringScalarExpression,
    StringValue, TextScalarExpression, ValueType,
};
use otel_arrow_dfe_config::SignalType;
use otel_arrow_dfe_engine::pdata_context::NodeBindings;
use otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType;
use otel_arrow_dfe_pdata::otlp::metrics::MetricType;
use otel_arrow_dfe_pdata::schema::{UTC_TIME_ZONE, consts};
use regex::Regex;

use crate::error::{Error, Result};
use crate::pipeline::expr::batch::NotBatchEval;
use crate::pipeline::expr::batch::SignalTypePredicate;
use crate::pipeline::expr::planner::func::{
    BatchEvalFuncDef, DataFusionFunctionDef, FunctionDefinition,
};
use crate::pipeline::expr::types::{
    ExprLogicalType, attribute_field_type, cast_expr, coerce_arithmetic, data_point_field_type,
    nested_struct_field_type, root_field_type,
};
use crate::pipeline::expr::{
    DataScope, JoinKind, LeafEval, MissingDataBehaviour, RootParentStruct, ScopedExpr,
    ShortCircuitStrategy, VALUE_COLUMN_NAME, arg_column_name,
};
use crate::pipeline::functions::anyval_aware::AnyValueAwareFunc;
use crate::pipeline::functions::anyval_nullability::anyval_nullability;
use crate::pipeline::functions::anyval_to_concrete::{AnyValToConcreteFunc, any_val_to_concrete};
use crate::pipeline::functions::arith::anyval_arith;
use crate::pipeline::functions::compare::CompareFunc;
use crate::pipeline::functions::de_dictionary::de_dict;
use crate::pipeline::functions::expr_fn::contains;
use crate::pipeline::functions::is_type::{self, IsTypeFunc};
use crate::pipeline::functions::regex_match::RegexMatchFunc;
use crate::pipeline::functions::{arity_range, regexp_substr, substring};
use crate::pipeline::planner::{ColumnAccessor, RecordType};
use crate::pipeline::project::Projection;

pub(crate) mod func;

/// Planner that converts AST expressions into `ScopedExpr` execution trees.
pub(crate) struct ExprPlanner<'a> {
    /// Whether attribute key matching should be case-sensitive. Defaults to `true`.
    /// When `false`, attribute key filtering uses case-insensitive comparison.
    attr_key_case_sensitive: bool,

    /// Which type within the OTel data-model hierarchy should be treated as the root record
    /// the expression that is being planned.
    record_type: RecordType,

    /// Context bindings associated the the DFE component instance that will evaluate the
    /// query-engine pipeline containing the expression being planned.
    node_bindings: &'a NodeBindings,
}

/// Intermediate planning result that carries type information alongside the `ScopedExpr`
pub(crate) struct PlannedOp {
    pub expr: ScopedExpr,
    pub expr_type: ExprLogicalType,
    // TODO: get rid of this field
    pub requires_dict_downcast: bool,
}

impl<'a> ExprPlanner<'a> {
    /// Creates a new `ExprPlanner`
    pub fn new(
        attr_key_case_sensitive: bool,
        record_type: RecordType,
        node_bindings: &'a NodeBindings,
    ) -> Self {
        Self {
            attr_key_case_sensitive,
            record_type,
            node_bindings,
        }
    }

    /// Plan a `ScalarExpression` into a `ScopedExpr` that produces a value
    pub fn plan_scalar(
        &self,
        expr: &ScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<PlannedOp> {
        match expr {
            ScalarExpression::Source(source_scalar_expr) => {
                let value_accessor = source_scalar_expr.get_value_accessor();
                let column_accessor =
                    ColumnAccessor::try_from_value_accessor(value_accessor, &self.record_type)?;

                match column_accessor {
                    ColumnAccessor::ColumnName(column_name) => {
                        let field_type = match &self.record_type {
                            RecordType::Signal(signal_context) => root_field_type(
                                &column_name,
                                signal_context,
                            )
                            .ok_or_else(|| Error::InvalidPipelineError {
                                cause: format!(
                                    "unknown field {column_name} for signal type {signal_context:?}"
                                ),
                                query_location: Some(
                                    source_scalar_expr.get_query_location().clone(),
                                ),
                            }),
                            RecordType::DataPoint(dp_context) => data_point_field_type(
                                &column_name,
                                dp_context,
                            )
                            .ok_or_else(|| Error::InvalidPipelineError {
                                cause: format!(
                                    "unknown field {column_name} for data point type {dp_context:?}"
                                ),
                                query_location: Some(
                                    source_scalar_expr.get_query_location().clone(),
                                ),
                            }),
                            RecordType::Attributes => attribute_field_type(&column_name)
                                .ok_or_else(|| Error::InvalidPipelineError {
                                    cause: format!("unknown field {column_name} for attribute"),
                                    query_location: Some(
                                        source_scalar_expr.get_query_location().clone(),
                                    ),
                                }),
                        }?;
                        Ok(PlannedOp {
                            expr: ScopedExpr::Eval {
                                scope: DataScope::Record,
                                eval: LeafEval::new_df_expr(col(column_name), false)?,
                            },
                            expr_type: field_type,
                            requires_dict_downcast: false,
                        })
                    }
                    ColumnAccessor::StructCol(column_name, struct_field_name) => {
                        let field_type = nested_struct_field_type(&struct_field_name)
                            .ok_or_else(|| Error::InvalidPipelineError {
                                cause: format!(
                                    "unknown field {struct_field_name} on {column_name} struct column"
                                ),
                                query_location: Some(
                                    source_scalar_expr.get_query_location().clone(),
                                ),
                            })?;

                        // TODO revisit whether these should always be Parent
                        let is_child = !matches!(self.record_type, RecordType::Signal(_));
                        let data_scope = match column_name {
                            consts::RESOURCE if is_child => {
                                DataScope::Parent(RootParentStruct::Resource)
                            }
                            consts::SCOPE if is_child => DataScope::Parent(RootParentStruct::Scope),
                            _ => DataScope::Record,
                        };
                        Ok(PlannedOp {
                            expr: ScopedExpr::Eval {
                                scope: data_scope,
                                eval: LeafEval::new_df_expr(
                                    col(column_name).field(struct_field_name),
                                    false,
                                )?,
                            },
                            expr_type: field_type,
                            requires_dict_downcast: false,
                        })
                    }
                    ColumnAccessor::Attributes(attrs_id, key) => Ok(PlannedOp {
                        expr: ScopedExpr::Eval {
                            scope: DataScope::Attribute(attrs_id, key, Vec::new()),
                            eval: LeafEval::new_df_expr_with_key_case(
                                col(VALUE_COLUMN_NAME),
                                false,
                                self.attr_key_case_sensitive,
                            )?,
                        },
                        expr_type: ExprLogicalType::AnyValue,
                        requires_dict_downcast: false,
                    }),
                    ColumnAccessor::NestedAttribute(attrs_id, key, path) => Ok(PlannedOp {
                        expr: ScopedExpr::Eval {
                            scope: DataScope::Attribute(attrs_id, key, path),
                            eval: LeafEval::new_df_expr_with_key_case(
                                col(VALUE_COLUMN_NAME),
                                false,
                                self.attr_key_case_sensitive,
                            )?,
                        },
                        expr_type: ExprLogicalType::AnyValue,
                        requires_dict_downcast: false,
                    }),
                }
            }

            ScalarExpression::Static(static_scalar_expr) => {
                let (logical_expr, expr_type) = match static_scalar_expr {
                    StaticScalarExpression::Integer(int_expr) => {
                        (lit(int_expr.get_value()), ExprLogicalType::AnyInt)
                    }
                    StaticScalarExpression::Double(double_expr) => {
                        (lit(double_expr.get_value()), ExprLogicalType::Float64)
                    }
                    StaticScalarExpression::Boolean(bool_expr) => {
                        (lit(bool_expr.get_value()), ExprLogicalType::Boolean)
                    }
                    StaticScalarExpression::String(string_expr) => {
                        (lit(string_expr.get_value()), ExprLogicalType::String)
                    }
                    StaticScalarExpression::Null(_) => (Expr::default(), ExprLogicalType::AnyValue),
                    StaticScalarExpression::DateTime(dt_expr) => {
                        let val = dt_expr.get_value().timestamp_nanos_opt().ok_or_else(|| {
                            Error::ExecutionError {
                                cause: format!(
                                    "failed to convert {:?} to nanosecond timestamp",
                                    dt_expr
                                ),
                            }
                        })?;
                        // Tag the literal with UTC so it compares against
                        // OTAP timestamp columns, which are always UTC.
                        (
                            lit(ScalarValue::TimestampNanosecond(
                                Some(val),
                                Some(UTC_TIME_ZONE.into()),
                            )),
                            ExprLogicalType::TimestampNanosecond,
                        )
                    }
                    _ => {
                        return Err(Error::NotYetSupportedError {
                            message: format!(
                                "static scalar expression type not yet supported: {static_scalar_expr:?}"
                            ),
                        });
                    }
                };

                Ok(PlannedOp {
                    expr: ScopedExpr::Eval {
                        scope: DataScope::StaticScalar,
                        eval: LeafEval::new_df_expr(logical_expr, false)?,
                    },
                    expr_type,
                    requires_dict_downcast: false,
                })
            }

            ScalarExpression::Math(math_scalar_expr) => match math_scalar_expr {
                MathScalarExpression::Add(e) => self.plan_binary_math(e, Operator::Plus, functions),
                MathScalarExpression::Subtract(e) => {
                    self.plan_binary_math(e, Operator::Minus, functions)
                }
                MathScalarExpression::Multiply(e) => {
                    self.plan_binary_math(e, Operator::Multiply, functions)
                }
                MathScalarExpression::Divide(e) => {
                    self.plan_binary_math(e, Operator::Divide, functions)
                }
                MathScalarExpression::Modulus(e) => {
                    self.plan_binary_math(e, Operator::Modulo, functions)
                }
                other => Err(Error::NotYetSupportedError {
                    message: format!("math expression not yet supported {other:?}"),
                }),
            },

            ScalarExpression::Coalesce(coalesce_expr) => {
                self.plan_coalesce_expr(coalesce_expr, functions)
            }

            ScalarExpression::Convert(convert_scalar_expression) => {
                self.plan_type_cast_expr(convert_scalar_expression, functions)
            }

            ScalarExpression::InvokeFunction(invoke_expr) => {
                self.plan_function_invocation(invoke_expr, functions)
            }

            ScalarExpression::Slice(slice_expr) => {
                let start =
                    slice_expr
                        .get_range_start()
                        .ok_or_else(|| Error::InvalidPipelineError {
                            cause: "start index is required for substring".into(),
                            query_location: Some(slice_expr.get_query_location().clone()),
                        })?;

                let mut arg_exprs: Vec<&ScalarExpression> = vec![slice_expr.get_source(), start];
                if let Some(end) = slice_expr.get_range_length() {
                    arg_exprs.push(end);
                }

                let children = arg_exprs
                    .iter()
                    .map(|arg| {
                        self.plan_scalar(arg, functions)
                            .map(|planed_op| planed_op.expr)
                    })
                    .collect::<Result<Vec<_>>>()?;

                let arg_col_exprs: Vec<Expr> = (0..children.len())
                    .map(|i| any_val_to_concrete(col(arg_column_name(i)), AttributeValueType::Str))
                    .collect();
                let expr = ScopedExpr::JoinAndEval {
                    children,
                    eval: LeafEval::new_df_expr(
                        Expr::ScalarFunction(ScalarFunction::new_udf(substring(), arg_col_exprs)),
                        false,
                    )?,
                    join_kind: JoinKind::Inner,
                    missing_data: MissingDataBehaviour::PropagateMissing,
                    short_circuit: None,
                };

                Ok(PlannedOp {
                    expr,
                    expr_type: ExprLogicalType::String,
                    requires_dict_downcast: false,
                })
            }

            ScalarExpression::Text(text_expr) => self.plan_text_expr(text_expr, functions),

            ScalarExpression::Logical(logical_expr) => {
                let expr = self.plan_logical(logical_expr, functions)?;
                Ok(PlannedOp {
                    expr,
                    expr_type: ExprLogicalType::Boolean,
                    requires_dict_downcast: false,
                })
            }

            other_expr => Err(Error::NotYetSupportedError {
                message: format!("expression not yet supported {other_expr:?}"),
            }),
        }
    }

    /// Plan a `LogicalExpression` into a `ScopedExpr` that produces a boolean.
    pub fn plan_logical(
        &self,
        expr: &LogicalExpression,
        functions: &[PipelineFunction],
    ) -> Result<ScopedExpr> {
        match expr {
            LogicalExpression::EqualTo(eq_expr) => {
                // check for signal type check pattern first
                if let Some(type_check_expr) = self.try_plan_as_type_check(
                    eq_expr.get_left(),
                    Operator::Eq,
                    eq_expr.get_right(),
                    functions,
                )? {
                    return Ok(type_check_expr);
                }

                let case_sensitive = !eq_expr.get_case_insensitive();
                self.plan_comparison(
                    eq_expr.get_left(),
                    Operator::Eq,
                    eq_expr.get_right(),
                    case_sensitive,
                    functions,
                )
            }

            LogicalExpression::GreaterThan(gt_expr) => self.plan_comparison(
                gt_expr.get_left(),
                Operator::Gt,
                gt_expr.get_right(),
                true,
                functions,
            ),

            LogicalExpression::GreaterThanOrEqualTo(gte_expr) => self.plan_comparison(
                gte_expr.get_left(),
                Operator::GtEq,
                gte_expr.get_right(),
                true,
                functions,
            ),

            LogicalExpression::And(and_expr) => {
                let left = self.plan_logical(and_expr.get_left(), functions)?;
                let right = self.plan_logical(and_expr.get_right(), functions)?;
                let left_planned = PlannedOp {
                    expr: left,
                    expr_type: ExprLogicalType::Boolean,
                    requires_dict_downcast: false,
                };
                let right_planned = PlannedOp {
                    expr: right,
                    expr_type: ExprLogicalType::Boolean,
                    requires_dict_downcast: false,
                };

                let left = left_planned.expr;
                let right = right_planned.expr;
                Ok(ScopedExpr::JoinAndEval {
                    children: vec![left, right],
                    eval: LeafEval::new_df_expr(
                        col(arg_column_name(0)).and(col(arg_column_name(1))),
                        false,
                    )?,
                    join_kind: JoinKind::Inner,
                    missing_data: MissingDataBehaviour::Return(ScalarValue::Boolean(Some(false))),
                    short_circuit: Some(ShortCircuitStrategy::And),
                })
            }

            LogicalExpression::Or(or_expr) => {
                let left = self.plan_logical(or_expr.get_left(), functions)?;
                let right = self.plan_logical(or_expr.get_right(), functions)?;
                let left_planned = PlannedOp {
                    expr: left,
                    expr_type: ExprLogicalType::Boolean,
                    requires_dict_downcast: false,
                };
                let right_planned = PlannedOp {
                    expr: right,
                    expr_type: ExprLogicalType::Boolean,
                    requires_dict_downcast: false,
                };
                let left = left_planned.expr;
                let right = right_planned.expr;

                Ok(ScopedExpr::JoinAndEval {
                    children: vec![left, right],
                    eval: LeafEval::new_df_expr(
                        col(arg_column_name(0)).or(col(arg_column_name(1))),
                        false,
                    )?,
                    join_kind: JoinKind::Outer,
                    missing_data: MissingDataBehaviour::Project(ScalarValue::Boolean(Some(false))),
                    short_circuit: Some(ShortCircuitStrategy::Or),
                })
            }

            LogicalExpression::Not(not_expr) => {
                let inner_expr = not_expr.get_inner_expression();

                // The parser will plan Lt/LtEq as Not(GtEq)/Not(Gt) - we look for this pattern and
                // simply plan comparison with the correct operator when its encountered
                match inner_expr {
                    LogicalExpression::GreaterThan(gt_expr) => {
                        return self.plan_comparison(
                            gt_expr.get_left(),
                            Operator::LtEq,
                            gt_expr.get_right(),
                            false,
                            functions,
                        );
                    }
                    LogicalExpression::GreaterThanOrEqualTo(gte_expr) => {
                        return self.plan_comparison(
                            gte_expr.get_left(),
                            Operator::Lt,
                            gte_expr.get_right(),
                            false,
                            functions,
                        );
                    }
                    _ => {}
                }

                let inner = self.plan_logical(inner_expr, functions)?;
                Ok(match inner {
                    ScopedExpr::Eval { scope, eval } => match eval {
                        LeafEval::DatafusionExpr {
                            logical_expr,
                            physical_expr: _,
                            projection,
                            projection_opts,
                            attr_key_case_sensitive,
                            missing_data_passes,
                        } => ScopedExpr::Eval {
                            scope,
                            eval: LeafEval::DatafusionExpr {
                                logical_expr: not(logical_expr),
                                physical_expr: None,
                                projection,
                                projection_opts,
                                attr_key_case_sensitive,
                                missing_data_passes: !missing_data_passes,
                            },
                        },
                        // BatchEval always produces a scalar boolean; wrap it in
                        // NotBatchEval to invert the result at evaluation time.
                        LeafEval::BatchEval(pred) => ScopedExpr::Eval {
                            scope,
                            eval: LeafEval::BatchEval(Box::new(NotBatchEval(pred))),
                        },
                    },
                    ScopedExpr::JoinAndEval {
                        children,
                        eval,
                        join_kind,
                        missing_data,
                        short_circuit,
                    } => match eval {
                        LeafEval::DatafusionExpr {
                            logical_expr,
                            physical_expr: _,
                            projection,
                            projection_opts,
                            attr_key_case_sensitive,
                            missing_data_passes,
                        } => ScopedExpr::JoinAndEval {
                            children,
                            join_kind,
                            // TODO this might not be right - should be inverted I think
                            missing_data,
                            short_circuit: short_circuit.map(|s| s.invert()),
                            eval: LeafEval::DatafusionExpr {
                                logical_expr: not(logical_expr),
                                physical_expr: None,
                                projection,
                                projection_opts,
                                attr_key_case_sensitive,
                                missing_data_passes: !missing_data_passes,
                            },
                        },
                        // BatchEval in JoinAndEval: wrap in NotBatchEval to invert the scalar boolean.
                        LeafEval::BatchEval(pred) => ScopedExpr::JoinAndEval {
                            children,
                            eval: LeafEval::BatchEval(Box::new(NotBatchEval(pred))),
                            join_kind,
                            missing_data,
                            short_circuit,
                        },
                    },
                })
            }

            LogicalExpression::Contains(contains_expr) => {
                self.plan_contains(contains_expr, functions)
            }

            LogicalExpression::Matches(matches_expr) => self.plan_matches(matches_expr, functions),

            LogicalExpression::Scalar(scalar_expr) => match scalar_expr {
                ScalarExpression::Static(StaticScalarExpression::Boolean(bool_val)) => {
                    Ok(ScopedExpr::Eval {
                        scope: DataScope::StaticScalar,
                        eval: LeafEval::new_df_expr(lit(bool_val.get_value()), false)?,
                    })
                }
                other => {
                    let planned = self.plan_scalar(other, functions)?;
                    Ok(planned.expr)
                }
            },
        }
    }

    fn plan_binary_math(
        &self,
        binary_expr: &BinaryMathematicalScalarExpression,
        operator: Operator,
        functions: &[PipelineFunction],
    ) -> Result<PlannedOp> {
        let mut left = self.plan_scalar(binary_expr.get_left_expression(), functions)?;
        let mut right = self.plan_scalar(binary_expr.get_right_expression(), functions)?;

        // extract mutable parts for coercion
        let (left_df_expr, right_df_expr, left_type, right_type) =
            extract_coercion_parts(&mut left, &mut right);

        let expr_type = match (left_df_expr, right_df_expr, left_type, right_type) {
            (Some(le), Some(re), Some(lt), Some(rt)) => coerce_arithmetic(le, lt, re, rt)
                .ok_or_else(|| Error::InvalidPipelineError {
                    cause: format!(
                        "could not coerce types for arithmetic: left type {:?}, right type {:?}",
                        left.expr_type, right.expr_type
                    ),
                    query_location: Some(binary_expr.get_query_location().clone()),
                })?,
            _ => {
                // one side is not an Eval(DatafusionExpr) node (e.g., a JoinAndEval or Bitmap node).
                // cannot coerce in this case, but the types might already be compatible.
                left.expr_type.clone()
            }
        };

        // Use the AnyValue-aware arithmetic UDF instead of DataFusion's built-in binary ops,
        // so that AnyValue struct columns are properly dispatched per-row.
        let expr = ScopedExpr::JoinAndEval {
            children: vec![left.expr, right.expr],
            join_kind: JoinKind::Inner,
            short_circuit: None,
            missing_data: MissingDataBehaviour::PropagateMissing,
            eval: LeafEval::new_df_expr(
                anyval_arith(col(arg_column_name(0)), operator, col(arg_column_name(1))),
                true,
            )?,
        };
        Ok(PlannedOp {
            expr,
            expr_type,
            requires_dict_downcast: true,
        })
    }

    fn plan_coalesce_expr(
        &self,
        coalesce_expr: &CoalesceScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<PlannedOp> {
        let arg_col_exprs: Vec<Expr> = (0..coalesce_expr.get_expressions().len())
            .map(|i| anyval_nullability(col(arg_column_name(i))))
            .collect();
        // DataFusion's `coalesce` UDF does not support direct physical evaluation; the optimizer
        // rewrites it via `CoalesceFunc::simplify`. Reuse that implementation here.
        let coalesce_func = CoalesceFunc::new();
        let simplify_result = coalesce_func
            .simplify(arg_col_exprs, &SimplifyContext::default())
            .map_err(Error::from)?;

        let case_expr = match simplify_result {
            ExprSimplifyResult::Simplified(expr) => expr,
            ExprSimplifyResult::Original(_) => {
                return Err(Error::InvalidPipelineError {
                    cause: "expected coalesce simplify to produce a single expression".into(),
                    query_location: None,
                });
            }
        };

        // // Wrap every `arg_N` column reference in `anyval_nullability` so that empty-value
        // // AnyValue structs are treated as null by the IS NOT NULL checks in the CASE expression.
        // let case_expr = transform_coalesce_case(case_expr);

        let children = coalesce_expr
            .get_expressions()
            .iter()
            .map(|arg| {
                self.plan_scalar(arg, functions)
                    .map(|planed_op| planed_op.expr)
            })
            .collect::<Result<Vec<_>>>()?;

        let expr = ScopedExpr::JoinAndEval {
            children,
            eval: LeafEval::new_df_expr_with_key_case(
                case_expr,
                true,
                self.attr_key_case_sensitive,
            )?,
            join_kind: JoinKind::Outer,
            missing_data: MissingDataBehaviour::Project(ScalarValue::Null),
            short_circuit: None,
        };

        Ok(PlannedOp {
            expr,
            // Like `concat`, mixed attribute columns (often dictionary-encoded) and literals need
            // dictionary downcasting before CASE can build a single array.
            expr_type: ExprLogicalType::AnyValue,
            requires_dict_downcast: true,
        })
    }

    fn plan_function_invocation(
        &self,
        invoke_expr: &InvokeFunctionScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<PlannedOp> {
        let function_id = invoke_expr.get_function_id();
        let function = functions
            .get(function_id)
            .ok_or_else(|| Error::InvalidPipelineError {
                cause: format!("function id {function_id} not found"),
                query_location: Some(invoke_expr.get_query_location().clone()),
            })?;

        let PipelineFunctionImplementation::External(func_name) = function.get_implementation()
        else {
            return Err(Error::NotYetSupportedError {
                message: "Only external functions currently supported in expression".into(),
            });
        };

        match FunctionDefinition::from_func_name(func_name.as_ref()) {
            Some(FunctionDefinition::BatchEval(batch_eval_func_def)) => {
                self.plan_batch_eval_function_invocation(invoke_expr, batch_eval_func_def)
            }
            Some(FunctionDefinition::DataFusion(df_udf)) => {
                self.plan_df_function_invocation(invoke_expr, functions, func_name.as_ref(), df_udf)
            }
            None => Err(Error::InvalidPipelineError {
                cause: format!("Unknown function '{func_name}"),
                query_location: Some(invoke_expr.get_query_location().clone()),
            }),
        }
    }

    fn plan_batch_eval_function_invocation(
        &self,
        invoke_expr: &InvokeFunctionScalarExpression,
        batch_eval_func_def: BatchEvalFuncDef,
    ) -> Result<PlannedOp> {
        let batch_eval = batch_eval_func_def.create(
            self.node_bindings,
            invoke_expr.get_arguments(),
            Some(invoke_expr.get_query_location()),
        )?;

        Ok(PlannedOp {
            expr: ScopedExpr::Eval {
                scope: DataScope::Record,
                eval: LeafEval::BatchEval(batch_eval),
            },
            expr_type: batch_eval_func_def.logical_type().clone(),
            requires_dict_downcast: false,
        })
    }

    fn plan_df_function_invocation(
        &self,
        invoke_expr: &InvokeFunctionScalarExpression,
        functions: &[PipelineFunction],
        func_name: &str,
        df_udf: DataFusionFunctionDef,
    ) -> Result<PlannedOp> {
        let invoke_arg_exprs = invoke_expr.get_arguments();
        let num_args = invoke_arg_exprs.len();

        // check we've bee supplied the correct number of args
        if let Some(arity_range) = arity_range(&df_udf.scalar_udf.signature().type_signature)
            && !arity_range.contains(&num_args)
        {
            return Err(Error::InvalidPipelineError {
                cause: format!(
                    "function '{func_name}' expects {} arguments. Received {num_args}",
                    if arity_range.len() > 1 {
                        format!("{}-{}", arity_range.start, arity_range.end - 1)
                    } else {
                        format!("{}", arity_range.start)
                    }
                ),
                query_location: Some(invoke_expr.get_query_location().clone()),
            });
        }
        let scalar_arg_exprs = invoke_arg_exprs
            .iter()
            .map(|arg| match arg {
                InvokeFunctionArgument::Scalar(scalar_expr) => Ok(scalar_expr),
                InvokeFunctionArgument::MutableValue(_) => Err(Error::NotYetSupportedError {
                    message: "Mutable value as function argument not yet supported in expression"
                        .into(),
                }),
            })
            .collect::<Result<Vec<_>>>()?;
        let children = scalar_arg_exprs
            .iter()
            .map(|arg| {
                self.plan_scalar(arg, functions)
                    .map(|planed_op| planed_op.expr)
            })
            .collect::<Result<Vec<_>>>()?;

        let arg_col_exprs: Vec<Expr> = if df_udf.accepts_any_value {
            // Use raw column names — AnyValueAwareFunc handles runtime type resolution
            // and dictionary-decoding internally.
            (0..children.len())
                .map(|i| col(arg_column_name(i)))
                .collect()
        } else {
            // Original behavior: wrap each arg with any_val_to_concrete
            children
                .iter()
                .enumerate()
                .map(|(i, child)| {
                    let mut expr =
                        any_val_to_concrete(col(arg_column_name(i)), AttributeValueType::Str);
                    if df_udf.requires_dict_downcast {
                        expr = de_dict(expr);
                    }
                    expr
                })
                .collect()
        };

        // Wrap the inner UDF with AnyValueAwareFunc when the flag is set
        let udf_for_expr: Arc<ScalarUDF> = if df_udf.accepts_any_value {
            Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(
                AnyValueAwareFunc::new(Arc::clone(&df_udf.scalar_udf)),
            )))
        } else {
            Arc::clone(&df_udf.scalar_udf)
        };

        let mut logical_expr =
            Expr::ScalarFunction(ScalarFunction::new_udf(udf_for_expr, arg_col_exprs));

        if let Some(data_type) = df_udf.cast_result_to {
            logical_expr = cast(logical_expr, data_type);
        }

        let expr = ScopedExpr::JoinAndEval {
            children,
            eval: LeafEval::new_df_expr(logical_expr, df_udf.requires_dict_downcast)?,
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
        };

        Ok(PlannedOp {
            expr,
            expr_type: df_udf.return_type,
            requires_dict_downcast: df_udf.requires_dict_downcast,
        })
    }

    fn plan_text_expr(
        &self,
        text_expr: &TextScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<PlannedOp> {
        match text_expr {
            TextScalarExpression::Concat(combine_expr) => {
                self.plan_concat_expr(combine_expr, functions)
            }
            TextScalarExpression::Join(join_expr) => self.plan_join_text_expr(join_expr, functions),
            TextScalarExpression::Replace(replace_expr) => {
                self.plan_replace_text_expr(replace_expr, functions)
            }
            TextScalarExpression::Capture(capture_expr) => {
                self.plan_capture_text_expr(capture_expr, functions)
            }
        }
    }

    fn plan_concat_expr(
        &self,
        combine_expr: &CombineScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<PlannedOp> {
        match combine_expr.get_values_expression() {
            ScalarExpression::Collection(CollectionScalarExpression::List(list_expr)) => {
                let children = list_expr
                    .get_value_expressions()
                    .iter()
                    .map(|arg| {
                        self.plan_scalar(arg, functions)
                            .map(|planed_op| planed_op.expr)
                    })
                    .collect::<Result<Vec<_>>>()?;

                let arg_col_exprs: Vec<Expr> = (0..children.len())
                    .map(|i| {
                        cast(
                            any_val_to_concrete(col(arg_column_name(i)), AttributeValueType::Str),
                            DataType::Utf8,
                        )
                    })
                    .collect();
                let expr = ScopedExpr::JoinAndEval {
                    children,
                    eval: LeafEval::new_df_expr(
                        Expr::ScalarFunction(ScalarFunction::new_udf(concat(), arg_col_exprs)),
                        true,
                    )?,
                    join_kind: JoinKind::Inner,
                    missing_data: MissingDataBehaviour::PropagateMissing,
                    short_circuit: None,
                };
                Ok(PlannedOp {
                    expr,
                    expr_type: ExprLogicalType::String,
                    requires_dict_downcast: true,
                })
            }
            other => Err(Error::InvalidPipelineError {
                cause: format!(
                    "Unexpected scalar expression for CombineScalarExpression values {other:?}"
                ),
                query_location: Some(combine_expr.get_query_location().clone()),
            }),
        }
    }

    fn plan_join_text_expr(
        &self,
        join_expr: &JoinTextScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<PlannedOp> {
        match join_expr.get_values_expression() {
            ScalarExpression::Collection(CollectionScalarExpression::List(list_expr)) => {
                let children = [join_expr.get_separator_expression()]
                    .into_iter()
                    .chain(list_expr.get_value_expressions().iter())
                    .map(|arg| {
                        self.plan_scalar(arg, functions)
                            .map(|planed_op| planed_op.expr)
                    })
                    .collect::<Result<Vec<_>>>()?;

                let arg_col_exprs: Vec<Expr> = (0..children.len())
                    .map(|i| {
                        cast(
                            any_val_to_concrete(col(arg_column_name(i)), AttributeValueType::Str),
                            DataType::Utf8,
                        )
                    })
                    .collect();
                let expr = ScopedExpr::JoinAndEval {
                    children,
                    eval: LeafEval::new_df_expr(
                        Expr::ScalarFunction(ScalarFunction::new_udf(concat_ws(), arg_col_exprs)),
                        true,
                    )?,
                    join_kind: JoinKind::Inner,
                    missing_data: MissingDataBehaviour::PropagateMissing,
                    short_circuit: None,
                };
                Ok(PlannedOp {
                    expr,
                    expr_type: ExprLogicalType::String,
                    requires_dict_downcast: true,
                })
            }
            other => Err(Error::InvalidPipelineError {
                cause: format!(
                    "Unexpected scalar expression for JoinTextScalarExpression values {other:?}"
                ),
                query_location: Some(join_expr.get_query_location().clone()),
            }),
        }
    }

    fn plan_replace_text_expr(
        &self,
        replace_expr: &ReplaceTextScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<PlannedOp> {
        let children = [
            replace_expr.get_haystack_expression(),
            replace_expr.get_needle_expression(),
            replace_expr.get_replacement_expression(),
        ]
        .iter()
        .map(|arg| {
            self.plan_scalar(arg, functions)
                .map(|planed_op| planed_op.expr)
        })
        .collect::<Result<Vec<_>>>()?;

        let arg_col_exprs: Vec<Expr> = (0..children.len())
            .map(|i| {
                cast(
                    any_val_to_concrete(col(arg_column_name(i)), AttributeValueType::Str),
                    DataType::Utf8,
                )
            })
            .collect();
        let expr = ScopedExpr::JoinAndEval {
            children,
            eval: LeafEval::new_df_expr(
                Expr::ScalarFunction(ScalarFunction::new_udf(replace(), arg_col_exprs)),
                true,
            )?,
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
        };
        Ok(PlannedOp {
            expr,
            expr_type: ExprLogicalType::String,
            requires_dict_downcast: true,
        })
    }

    fn plan_capture_text_expr(
        &self,
        capture_expr: &CaptureTextScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<PlannedOp> {
        let capture_scalar_expr = match capture_expr.get_pattern() {
            ScalarExpression::Static(StaticScalarExpression::Regex(regexp_expr)) => {
                Cow::Owned(ScalarExpression::Static(StaticScalarExpression::String(
                    StringScalarExpression::new(
                        regexp_expr.get_query_location().clone(),
                        regexp_expr.get_value().as_str(),
                    ),
                )))
            }
            other => Cow::Borrowed(other),
        };

        let children = [
            capture_expr.get_haystack(),
            &capture_scalar_expr,
            capture_expr.get_capture_group(),
        ]
        .iter()
        .map(|arg| {
            self.plan_scalar(arg, functions)
                .map(|planed_op| planed_op.expr)
        })
        .collect::<Result<Vec<_>>>()?;

        let expr = ScopedExpr::JoinAndEval {
            children,
            eval: LeafEval::new_df_expr(
                Expr::ScalarFunction(ScalarFunction::new_udf(
                    regexp_substr(),
                    vec![
                        // source:
                        any_val_to_concrete(col(arg_column_name(0)), AttributeValueType::Str),
                        // other args:
                        col(arg_column_name(1)), // pattern
                        lit(1),                  // start
                        lit(1),                  // occurrence
                        Expr::default(),         // flags = literal Null
                        col(arg_column_name(2)), // group
                    ],
                )),
                false,
            )?,
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
        };

        Ok(PlannedOp {
            expr,
            expr_type: ExprLogicalType::String,
            requires_dict_downcast: false,
        })
    }

    fn plan_comparison(
        &self,
        left_expr: &ScalarExpression,
        operator: Operator,
        right_expr: &ScalarExpression,
        case_sensitive: bool,
        functions: &[PipelineFunction],
    ) -> Result<ScopedExpr> {
        let left_is_null = is_null_literal(left_expr);
        let right_is_null = is_null_literal(right_expr);

        // handle null comparisons specially
        if left_is_null || right_is_null {
            if operator != Operator::Eq {
                // TODO in the future we may want to relax this and return static false here
                return Err(Error::InvalidPipelineError {
                    cause: format!(
                        "cannot compare null using operator {operator}. only == is allowed"
                    ),
                    query_location: None,
                });
            }

            if left_is_null && right_is_null {
                // null == null -> always true
                return Ok(ScopedExpr::Eval {
                    scope: DataScope::StaticScalar,
                    eval: LeafEval::new_df_expr(lit(true), false)?,
                });
            }

            // one side is null, the other is a value expression
            let value_expr = if left_is_null { right_expr } else { left_expr };
            if let Some(null_compare) = self.plan_null_comparison(value_expr, functions)? {
                return Ok(null_compare);
            }
        }

        let mut left = self.plan_scalar(left_expr, functions)?;
        let mut right = self.plan_scalar(right_expr, functions)?;

        // TODO: eventually Comparefunc should just handle this so we don't need this
        // hack to coerce numberic types for comparison ...
        //
        // apply type coercion (ignore result type -- comparisons always produce bool)
        if let (Some(le), Some(re), Some(lt), Some(rt)) =
            extract_coercion_parts(&mut left, &mut right)
        {
            // TODO using coerce_arithmetic here is a trick to get numeric types to be cast to
            // compatible types for comparison. Eventually we should refactor the signature of
            // the type coercion helpers to make the intention more clear.
            let _ = coerce_arithmetic(le, lt, re, rt);
        }

        let join_kind = match operator {
            Operator::Eq | Operator::GtEq | Operator::LtEq => JoinKind::Outer,
            _ => JoinKind::Inner,
        };

        return Ok(ScopedExpr::JoinAndEval {
            children: vec![left.expr, right.expr],
            eval: LeafEval::new_df_expr(
                CompareFunc::new_expr(
                    col(arg_column_name(0)),
                    operator,
                    col(arg_column_name(1)),
                    case_sensitive,
                ),
                false,
            )?,
            join_kind,
            missing_data: MissingDataBehaviour::Project(ScalarValue::Null),
            short_circuit: None,
        });
    }

    /// Plan a null comparison: `<value_expr> == null`.
    ///
    /// For column references: produces `col.is_null()`
    /// For struct columns: produces `col(struct).field(name).is_null()`
    /// For attributes: returns `None` so the comparison falls through to
    /// `plan_comparison`, which handles it via the `CompareFunc` UDF.
    /// For batch-eval scalars (e.g. metadata access functions): broadcasts the scalar to the
    /// record length then produces `is_null()` over the resulting column
    fn plan_null_comparison(
        &self,
        value_expr: &ScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<Option<ScopedExpr>> {
        // try to resolve the expression as a column accessor
        if let ScalarExpression::Source(source_expr) = value_expr {
            let value_accessor = source_expr.get_value_accessor();
            if let Ok(column_accessor) =
                ColumnAccessor::try_from_value_accessor(value_accessor, &self.record_type)
            {
                return match column_accessor {
                    ColumnAccessor::ColumnName(col_name) => {
                        let is_null_expr = if col_name == crate::consts::BODY_FIELD_NAME {
                            // body null check -- check all sub-fields
                            col(col_name).is_null()
                        } else {
                            col(col_name).is_null()
                        };
                        Ok(Some(ScopedExpr::Eval {
                            scope: DataScope::Record,
                            eval: LeafEval::new_df_expr(is_null_expr, false)?,
                        }))
                    }
                    ColumnAccessor::StructCol(struct_name, field_name) => {
                        Ok(Some(ScopedExpr::Eval {
                            scope: DataScope::Record,
                            eval: LeafEval::new_df_expr(
                                col(struct_name).field(field_name).is_null(),
                                false,
                            )?,
                        }))
                    }
                    ColumnAccessor::Attributes(_attrs_id, _key) => {
                        // attribute == null means the attribute key does not exist.
                        // We return None here so this falls through to plan_comparison,
                        // which handles it via the CompareFunc UDF (compare_anyvalue_with_null).
                        Ok(None)
                    }
                    ColumnAccessor::NestedAttribute(_attrs_id, _key, _path) => {
                        // nested attribute == null means the key or nested path does not exist.
                        // We return None here so this falls through to plan_comparison,
                        // which handles it via the CompareFunc UDF (compare_anyvalue_with_null).
                        Ok(None)
                    }
                };
            }
        }

        // When the value expression cannot be evaluated directly as a DataFusion expression (for
        // example a batch-eval scalar such as a metadata access function), evaluate it as a using
        // the OTAP engine to a columnar value, then evaluate DataFusion on single column batch.
        let value = self.plan_scalar(value_expr, functions)?;
        if !value.expr.is_df_eval_expr() {
            return Ok(Some(ScopedExpr::JoinAndEval {
                children: vec![value.expr],
                join_kind: JoinKind::Outer,
                short_circuit: None,
                missing_data: MissingDataBehaviour::Project(ScalarValue::Null),
                eval: LeafEval::new_df_expr(col(arg_column_name(0)).is_null(), true)?,
            }));
        }

        Ok(None)
    }

    fn plan_contains(
        &self,
        contains_expr: &otel_arrow_contrib_data_engine_expressions::ContainsLogicalExpression,
        functions: &[PipelineFunction],
    ) -> Result<ScopedExpr> {
        let mut haystack = self.plan_scalar(contains_expr.get_haystack(), functions)?;
        let mut needle = self.plan_scalar(contains_expr.get_needle(), functions)?;

        // for body column, resolve to body.str for text contains
        let has_body_field = is_body_planned_op(&haystack);
        if has_body_field {
            rewrite_body_expr(&mut haystack, consts::ATTRIBUTE_STR);
        }
        if is_body_planned_op(&needle) {
            rewrite_body_expr(&mut needle, consts::ATTRIBUTE_STR);
        }

        // for attribute-level mode, resolve col("value") to col("str") since
        // contains always operates on string columns
        if self.record_type.is_attribute() {
            if is_attr_value_column(&haystack) {
                rewrite_attr_value_column(&mut haystack, consts::ATTRIBUTE_STR);
            }
            if is_attr_value_column(&needle) {
                rewrite_attr_value_column(&mut needle, consts::ATTRIBUTE_STR);
            }
        }
        Ok(ScopedExpr::JoinAndEval {
            children: vec![haystack.expr, needle.expr],
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
            eval: LeafEval::new_df_expr(
                contains(
                    any_val_to_concrete(col(arg_column_name(0)), AttributeValueType::Str),
                    any_val_to_concrete(col(arg_column_name(1)), AttributeValueType::Str),
                ),
                true,
            )?,
        })
    }

    /// Try to produce a fused attribute `contains` expression.
    ///
    /// When the haystack is `attributes["key"]` and the needle is a string literal,
    /// produces: `col("key").eq(lit("key")).and(contains(col("str"), lit("needle")))`
    fn try_plan_fused_attr_contains(
        &self,
        haystack: &PlannedOp,
        needle: &PlannedOp,
    ) -> Result<Option<ScopedExpr>> {
        // Haystack must be an attribute access, needle must be a static string literal
        let (attrs_id, key) = match haystack.expr.eval_scope() {
            Some(DataScope::Attribute(id, key, path)) if path.is_empty() => (*id, key.clone()),
            _ => return Ok(None),
        };

        if !is_simple_attr_value_column(haystack) {
            return Ok(None);
        }

        if !matches!(needle.expr.eval_scope(), Some(DataScope::StaticScalar)) {
            return Ok(None);
        }

        if !matches!(needle.expr_type, ExprLogicalType::String) {
            return Ok(None);
        }

        let needle_expr = match needle.expr.as_df_eval_expr_ref() {
            Some(expr) => expr.clone(),
            None => return Ok(None),
        };

        let key_filter = if self.attr_key_case_sensitive {
            col(consts::ATTRIBUTE_KEY).eq(lit(&key))
        } else {
            col(consts::ATTRIBUTE_KEY).ilike(lit(escape_like_pattern(&key)))
        };

        let value_contains = contains(col(consts::ATTRIBUTE_STR), needle_expr);

        let fused_expr = key_filter.and(value_contains);

        Ok(Some(ScopedExpr::Eval {
            scope: DataScope::AttributesAll(attrs_id),
            eval: LeafEval::new_df_expr(fused_expr, false)?,
        }))
    }

    fn plan_matches(
        &self,
        matches_expr: &otel_arrow_contrib_data_engine_expressions::MatchesLogicalExpression,
        functions: &[PipelineFunction],
    ) -> Result<ScopedExpr> {
        let pattern = match matches_expr.get_pattern() {
            ScalarExpression::Static(StaticScalarExpression::Regex(regex)) => regex.get_value(),
            _ => {
                return Err(Error::InvalidPipelineError {
                    cause: "expected pattern to be a static regex".into(),
                    query_location: Some(matches_expr.get_query_location().clone()),
                });
            }
        };

        let mut haystack = self.plan_scalar(matches_expr.get_haystack(), functions)?;
        // When the haystack cannot be evaluated directly as a DataFusion expression (for example a
        // batch-eval scalar such as a metadata access function), eval the inner expression to get
        // the columnar value then apply regex match to this single column
        if !haystack.expr.is_df_eval_expr() {
            return Ok(ScopedExpr::JoinAndEval {
                children: vec![haystack.expr],
                join_kind: JoinKind::Inner,
                missing_data: MissingDataBehaviour::PropagateMissing,
                short_circuit: None,
                eval: LeafEval::new_df_expr(
                    regex_match_expr(pattern, col(arg_column_name(0))),
                    true,
                )?,
            });
        }

        // for body column, resolve to body.str for regex matching
        let has_body_field = is_body_planned_op(&haystack);
        if has_body_field {
            rewrite_body_expr(&mut haystack, consts::ATTRIBUTE_STR);
        }

        // for attribute-level mode, resolve col("value") to col("str") since regex
        // matching always operates on string columns
        if self.record_type.is_attribute() && is_attr_value_column(&haystack) {
            rewrite_attr_value_column(&mut haystack, consts::ATTRIBUTE_STR);
        }

        let scope = haystack
            .expr
            .eval_scope()
            .cloned()
            .unwrap_or(DataScope::Record);
        let mut haystack_expr =
            haystack
                .expr
                .into_df_eval_expr()
                .ok_or_else(|| Error::InvalidPipelineError {
                    cause: "invalid input to match".into(),
                    query_location: None,
                })?;

        haystack_expr = any_val_to_concrete(haystack_expr, AttributeValueType::Str);

        let eval = if has_body_field {
            LeafEval::new_df_expr_anyval_as_struct(regex_match_expr(pattern, haystack_expr), false)?
        } else {
            LeafEval::new_df_expr_with_key_case(
                regex_match_expr(pattern, haystack_expr),
                false,
                self.attr_key_case_sensitive,
            )?
        };

        Ok(ScopedExpr::Eval { scope, eval })
    }

    /// Try to produce a fused attribute `matches` (regex) expression.
    ///
    /// When the haystack is `attributes["key"]` and the pattern is a static regex,
    /// produces: `col("key").eq(lit("key")).and(col("str") ~ lit("pattern"))`
    fn try_plan_fused_attr_matches(
        &self,
        haystack: &PlannedOp,
        pattern: &Regex,
    ) -> Result<Option<ScopedExpr>> {
        let (attrs_id, key) = match haystack.expr.eval_scope() {
            Some(DataScope::Attribute(id, key, path)) if path.is_empty() => (*id, key.clone()),
            _ => return Ok(None),
        };

        if !is_simple_attr_value_column(haystack) {
            return Ok(None);
        }

        let key_filter = if self.attr_key_case_sensitive {
            col(consts::ATTRIBUTE_KEY).eq(lit(&key))
        } else {
            col(consts::ATTRIBUTE_KEY).ilike(lit(escape_like_pattern(&key)))
        };

        let value_regex = regex_match_expr(pattern, col(consts::ATTRIBUTE_STR));

        let fused_expr = key_filter.and(value_regex);

        Ok(Some(ScopedExpr::Eval {
            scope: DataScope::AttributesAll(attrs_id),
            eval: LeafEval::new_df_expr(fused_expr, false)?,
        }))
    }

    /// Try to plan as a batch-level type check (e.g., `is Log`).
    fn try_plan_as_type_check(
        &self,
        left_expr: &ScalarExpression,
        operator: Operator,
        right_expr: &ScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<Option<ScopedExpr>> {
        match (left_expr, operator, right_expr) {
            (
                ScalarExpression::GetRecordType(_),
                Operator::Eq,
                ScalarExpression::Static(StaticScalarExpression::String(typename_expr)),
            ) => {
                if let RecordType::DataPoint(_) = &self.record_type {
                    return Err(Error::NotYetSupportedError {
                        message: "Checking record type for data points not yet supported".into(),
                    });
                }

                let type_name = typename_expr.get_value();
                let signal_type = match type_name {
                    "Log" => SignalType::Logs,
                    "Metric" => SignalType::Metrics,
                    "Span" => SignalType::Traces,
                    other if let Ok(metric_type) = MetricType::from_str(other) => {
                        // produce a plan that simply checks if the value in the "type" column
                        // is equivalent to the metric type discriminant. This will always quickly
                        // evaluate to `None` for non-metrics batches because projection will not
                        // find such a column and the result will  be interpreted as `false` in a
                        // filtering scenario
                        return Ok(Some(ScopedExpr::Eval {
                            scope: DataScope::Record,
                            eval: LeafEval::new_df_expr(
                                col(consts::METRIC_TYPE).eq(lit(metric_type as u8)),
                                false,
                            )?,
                        }));
                    }
                    _ => {
                        return Err(Error::InvalidPipelineError {
                            cause: format!("Unknown stream type name {type_name}"),
                            query_location: Some(right_expr.get_query_location().clone()),
                        });
                    }
                };

                Ok(Some(ScopedExpr::Eval {
                    scope: DataScope::Record,
                    eval: LeafEval::BatchEval(Box::new(SignalTypePredicate::new(signal_type))),
                }))
            }

            (
                ScalarExpression::GetType(get_type_expr),
                Operator::Eq,
                ScalarExpression::Static(StaticScalarExpression::String(typename_expr)),
            ) => {
                let expr_source = self.plan_scalar(get_type_expr.get_value(), functions)?;

                let type_name = typename_expr.get_value();
                let value_type = ValueType::from_str_opt(type_name).ok_or_else(|| {
                    Error::InvalidPipelineError {
                        cause: format!("Unknown type name {type_name}"),
                        query_location: Some(right_expr.get_query_location().clone()),
                    }
                })?;

                // Array, Map, and Null types have no standalone Arrow representation --
                // they only appear as subtypes inside AnyValue struct columns. Handle
                // them via the IsTypeFunc UDF on the AnyValue discriminator.
                if matches!(
                    value_type,
                    ValueType::Array | ValueType::Map | ValueType::Null
                ) {
                    use crate::pipeline::functions::is_type::IsTypeFunc;
                    use otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType;

                    if !matches!(
                        expr_source.expr_type,
                        ExprLogicalType::AnyValue | ExprLogicalType::AnyValueNumeric
                    ) {
                        return Ok(Some(ScopedExpr::Eval {
                            scope: DataScope::StaticScalar,
                            eval: LeafEval::new_df_expr(lit(false), false)?,
                        }));
                    }

                    let subtype = match value_type {
                        ValueType::Array => AttributeValueType::Slice,
                        ValueType::Map => AttributeValueType::Map,
                        ValueType::Null => AttributeValueType::Empty,
                        _ => unreachable!(),
                    };

                    // TODO - need to test this kind of expression on data point fields
                    let scope = expr_source
                        .expr
                        .eval_scope()
                        .cloned()
                        .unwrap_or(DataScope::Record);
                    let source_expr = expr_source.expr.into_df_eval_expr().ok_or_else(|| {
                        Error::InvalidPipelineError {
                            cause: "invalid input to match".into(),
                            query_location: None,
                        }
                    })?;

                    let is_type_expr = Expr::ScalarFunction(ScalarFunction::new_udf(
                        Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(
                            IsTypeFunc::for_any_value_subtype(subtype),
                        ))),
                        vec![source_expr],
                    ));

                    // Use eval_anyval_as_struct because the IsTypeFunc UDF
                    // operates directly on the AnyValue struct discriminator -- no
                    // type-based partitioning needed.
                    return Ok(Some(ScopedExpr::Eval {
                        scope,
                        eval: LeafEval::new_df_expr_anyval_as_struct(is_type_expr, false)?,
                    }));
                }

                let expected_type = match value_type {
                    ValueType::Boolean => ExprLogicalType::Boolean,
                    ValueType::Bytes => ExprLogicalType::Binary,
                    ValueType::DateTime => ExprLogicalType::TimestampNanosecond,
                    ValueType::Double => ExprLogicalType::Float64,
                    ValueType::Integer => ExprLogicalType::AnyInt,
                    ValueType::String => ExprLogicalType::String,
                    ValueType::TimeSpan => ExprLogicalType::DurationNanoSecond,
                    _ => {
                        return Err(Error::NotYetSupportedError {
                            message: format!(
                                "type check logical expression using type {value_type:?} not yet supported"
                            ),
                        });
                    }
                };

                if expr_source.expr_type == expected_type {
                    return Ok(Some(ScopedExpr::Eval {
                        scope: DataScope::StaticScalar,
                        eval: LeafEval::new_df_expr(lit(true), false)?,
                    }));
                }

                if expr_source.expr_type.is_concrete() {
                    return Ok(Some(ScopedExpr::Eval {
                        scope: DataScope::StaticScalar,
                        eval: LeafEval::new_df_expr(lit(false), false)?,
                    }));
                }
                let is_type_expr = Expr::ScalarFunction(ScalarFunction::new_udf(
                    Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(IsTypeFunc::new(
                        expected_type,
                    )))),
                    vec![col(arg_column_name(0))],
                ));

                Ok(Some(ScopedExpr::JoinAndEval {
                    children: vec![expr_source.expr],
                    eval: LeafEval::new_df_expr(is_type_expr, false)?,
                    join_kind: JoinKind::Inner,
                    missing_data: MissingDataBehaviour::Return(ScalarValue::Boolean(Some(false))),
                    short_circuit: None,
                }))

                // // dynamic type check using IsTypeFunc UDF
                // let scope = expr_source
                //     .expr
                //     .eval_scope()
                //     .cloned()
                //     .unwrap_or(DataScope::Record);
                // let source_expr = expr_source.expr.into_df_eval_expr().ok_or_else(|| {
                //     Error::InvalidPipelineError {
                //         cause: "invalid input to type check".into(),
                //         query_location: None,
                //     }
                // })?;
                //
                // let is_type_expr = Expr::ScalarFunction(ScalarFunction::new_udf(
                //     Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(IsTypeFunc::new(
                //         expected_type,
                //     )))),
                //     vec![source_expr],
                // ));
                //
                // Ok(Some(ScopedExpr::Eval {
                //     scope,
                //     eval: LeafEval::new_df_expr(is_type_expr, false)?,
                // }))
            }

            _ => Ok(None),
        }
    }

    fn plan_type_cast_expr(
        &self,
        convert_scalar_expression: &ConvertScalarExpression,
        functions: &[PipelineFunction],
    ) -> Result<PlannedOp> {
        // TODO there are opportunities to optimize this type conversion:
        //
        // The convert expression only specifies the logical type that the eval result
        // should be converted to. For now we're naively casting to the arrow data type
        // type which will may eventually be converted to yet another type for example:
        // - if the result is being used in assignment to a dictionary field, we may need
        //   to convert the cast result to a DictionaryArray
        // - in the cast of an integer type, the type may be converted to a different int
        //   according to arithmetic conversion rules or for assignment to a field of a
        //   different type of integer.
        //
        // We may do better here by:
        // a) implementing a UDF that can do a "logical cast", and apply the cast operation
        // to only dictionary values if that is what it receives as an argument
        // b) have an expression optimizer that can check for double casts, for example to
        // different integer types or from dict to non-dict arrays multiple times, and
        // collapsing into a single cast to the final target type.

        let (expr_logical_type, arrow_type, inner) = match convert_scalar_expression {
            ConvertScalarExpression::Integer(inner) => {
                (ExprLogicalType::AnyInt, DataType::Int64, inner)
            }
            ConvertScalarExpression::String(inner) => {
                (ExprLogicalType::String, DataType::Utf8, inner)
            }
            ConvertScalarExpression::Double(inner) => {
                (ExprLogicalType::Float64, DataType::Float64, inner)
            }
            ConvertScalarExpression::Boolean(inner) => {
                (ExprLogicalType::Boolean, DataType::Boolean, inner)
            }
            other => {
                return Err(Error::NotYetSupportedError {
                    message: format!("conversion expression not yet supported {other:?}"),
                });
            }
        };

        fn cast_leaf_eval(eval: &mut LeafEval, arrow_type: DataType) -> Result<()> {
            match eval {
                LeafEval::DatafusionExpr {
                    logical_expr,
                    projection_opts,
                    ..
                } => {
                    cast_expr(logical_expr, arrow_type);

                    // arrow-rs's "cast" implementation has a particular quirk where it will apply
                    // the cast to all the dictionary values before possibly expanding them into a
                    // non-dict encoded array. This includes dict values that are orphaned, which
                    // means if we have an expr like `attributes["stringified_int"] as Integer`,
                    // we will filter the attr record batch by this key and then must ensure there
                    // are no orphaned values in a post-filter, dict encoded values column, as
                    // these could cause the cast to unexpectedly fail
                    projection_opts.sanitize_dicts = true;

                    Ok(())
                }
                LeafEval::BatchEval(_) => {
                    // TODO add support for expressions such as `is Log as String` which would
                    // produce "true" for log batches, and false otherwise
                    //
                    // See https://github.com/open-telemetry/otel-arrow/issues/4708
                    Err(Error::NotYetSupportedError {
                        message: "casting result of batch expr eval not yet supported".into(),
                    })
                }
            }
        }

        let mut source = self.plan_scalar(inner.get_inner_expression(), functions)?;
        source.expr_type = expr_logical_type.clone();

        match &mut source.expr {
            ScopedExpr::Eval { eval, .. } | ScopedExpr::JoinAndEval { eval, .. } => {
                cast_leaf_eval(eval, arrow_type)?;
            }
        }

        Ok(source)
    }
}
//
// /// Walk a CASE expression produced by `CoalesceFunc::simplify` and wrap every
// /// `Column { name: "arg_N" }` reference (where N is a non-negative integer)
// /// in the `anyval_nullability` UDF call.
// ///
// /// This ensures that empty-value AnyValue structs (type=0 / Empty) are treated
// /// as null by the `IS NOT NULL` condition checks in the CASE expression.
// fn transform_coalesce_case(expr: Expr) -> Expr {
//     match expr {
//         // Top-level CASE: walk each when/then pair and the else branch.
//         Expr::Case(Case {
//             expr: base,
//             when_then_expr,
//             else_expr,
//         }) => {
//             let transformed_when_then: Vec<(Expr, Expr)> = when_then_expr
//                 .into_iter()
//                 .map(|(when, then)| (transform_coalesce_case(when), transform_coalesce_case(then)))
//                 .collect();
//             let transformed_else = else_expr.map(|e| Box::new(transform_coalesce_case(*e)));
//             Expr::Case(Case {
//                 expr: base.map(|e| Box::new(transform_coalesce_case(*e))),
//                 when_then_expr: transformed_when_then,
//                 else_expr: transformed_else,
//             })
//         }
//
//         // Column reference matching "arg_N" pattern -> wrap in anyval_nullability
//         Expr::Column(Column { ref name, .. }) if is_arg_column(name) => {
//             anyval_nullability(col(name))
//         }
//
//         // Recurse into other expressions
//         other => walk_expr(other, &transform_coalesce_case),
//     }
// }

/// Check if a column name matches the `arg_N` pattern (N is a non-negative integer).
fn is_arg_column(name: &str) -> bool {
    let prefix = "arg_";
    name.strip_prefix(prefix)
        .map_or(false, |rest| rest.parse::<usize>().is_ok())
}

// /// Recursively walk an expression tree, applying `f` to all sub-expressions.
// fn walk_expr(expr: Expr, f: &dyn Fn(Expr) -> Expr) -> Expr {
//     match expr {
//         Expr::Alias(alias) => Expr::Alias(std::sync::Arc::new(
//             alias
//                 .as_any()
//                 .downcast_ref::<datafusion_common::alias::Alias>()
//                 .unwrap_or(&*alias)
//                 .clone(),
//         )),
//         // We don't handle Alias specially here since coalesce output shouldn't
//         // have aliases; just recurse into the inner expression.
//         Expr::Alias(alias) => {
//             let inner = transform_coalesce_case(*alias.inner);
//             Expr::Alias(std::sync::Arc::new(datafusion_common::alias::Alias::new(
//                 inner,
//                 alias.table_name,
//                 alias.name,
//             )))
//         }
//         Expr::IsNotNull(inner) => {
//             Expr::IsNotNull(Box::new(f(transform_coalesce_case(*inner))))
//         }
//         Expr::IsNull(inner) => {
//             Expr::IsNull(Box::new(f(transform_coalesce_case(*inner))))
//         }
//         Expr::Not(inner) => {
//             Expr::Not(Box::new(f(transform_coalesce_case(*inner))))
//         }
//         Expr::Negative(inner) => {
//             Expr::Negative(Box::new(f(transform_coalesce_case(*inner))))
//         }
//         Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
//             Expr::BinaryExpr(std::sync::Arc::new(BinaryExpr::new(
//                 Box::new(f(transform_coalesce_case(*left))),
//                 op,
//                 Box::new(f(transform_coalesce_case(*right))),
//             )))
//         }
//         Expr::Like(like) => Expr::Like(std::sync::Arc::new(
//             like.with_expr(Box::new(f(transform_coalesce_case(*like.expr)))),
//         )),
//         Expr::SimilarTo(sim) => Expr::SimilarTo(std::sync::Arc::new(
//             sim.with_expr(Box::new(f(transform_coalesce_case(*sim.expr)))),
//         )),
//         Expr::InList {
//             expr,
//             list,
//             negated,
//         } => Expr::InList {
//             expr: Box::new(f(transform_coalesce_case(*expr))),
//             list: list
//                 .into_iter()
//                 .map(|e| f(transform_coalesce_case(e)))
//                 .collect(),
//             negated,
//         },
//         Expr::Between {
//             expr,
//             negated,
//             low,
//             high,
//         } => Expr::Between {
//             expr: Box::new(f(transform_coalesce_case(*expr))),
//             negated,
//             low: Box::new(f(transform_coalesce_case(*low))),
//             high: Box::new(f(transform_coalesce_case(*high))),
//         },
//         Expr::ScalarFunction(func) => {
//             let args: Vec<Expr> = func
//                 .args
//                 .into_iter()
//                 .map(|e| f(transform_coalesce_case(e)))
//                 .collect();
//             Expr::ScalarFunction(ScalarFunction::new_udf(
//                 func.func,
//                 args,
//             ))
//         }
//         Expr::ScalarUDF(scalar_udf) => {
//             let args: Vec<Expr> = scalar_udf
//                 .args
//                 .into_iter()
//                 .map(|e| f(transform_coalesce_case(e)))
//                 .collect();
//             Expr::ScalarUDF(datafusion::logical_expr::ScalarUDFExpr {
//                 fun: scalar_udf.fun,
//                 args,
//                 return_type: scalar_udf.return_type,
//                 id: scalar_udf.id,
//             })
//         }
//         Expr::AggregateFunction(agg) => {
//             let args: Vec<Expr> = agg
//                 .args
//                 .into_iter()
//                 .map(|e| f(transform_coalesce_case(e)))
//                 .collect();
//             Expr::AggregateFunction(datafusion::logical_expr::AggregateFunction::new(
//                 agg.fun,
//                 args,
//                 agg.distinct,
//                 agg.filter,
//                 agg.order_by,
//                 agg.null_treatment,
//             ))
//         }
//         Expr::WindowFunction(window) => {
//             let args: Vec<Expr> = window
//                 .args
//                 .args
//                 .into_iter()
//                 .map(|e| f(transform_coalesce_case(e)))
//                 .collect();
//             Expr::WindowFunction(datafusion::logical_expr::WindowFunction {
//                 fun: window.fun,
//                 args: datafusion::logical_expr::WindowFunctionArguments {
//                     args,
//                     partition_by: window.args.partition_by,
//                     order_by: window.args.order_by,
//                     window_frame: window.args.window_frame,
//                 },
//                 partition_by: window.partition_by,
//                 order_by: window.order_by,
//                 null_treatment: window.null_treatment,
//                 return_type: window.return_type,
//                 id: window.id,
//             })
//         }
//         Expr::GroupingSet(gs) => Expr::GroupingSet(match *gs {
//             datafusion::logical_expr::expr::GroupingSet::GroupingSets(lists) => {
//                 datafusion::logical_expr::expr::GroupingSet::GroupingSets(
//                     lists
//                         .into_iter()
//                         .map(|l| l.into_iter().map(|e| f(transform_coalesce_case(e))).collect())
//                         .collect(),
//                 )
//             }
//             datafusion::logical_expr::expr::GroupingSet::Rollup(list) => {
//                 datafusion::logical_expr::expr::GroupingSet::Rollup(
//                     list.into_iter().map(|e| f(transform_coalesce_case(e))).collect(),
//                 )
//             }
//             datafusion::logical_expr::expr::GroupingSet::Cube(list) => {
//                 datafusion::logical_expr::expr::GroupingSet::Cube(
//                     list.into_iter().map(|e| f(transform_coalesce_case(e))).collect(),
//                 )
//             }
//         }),
//         Expr::Literal(_) => expr,
//         Expr::Column(_) => expr,
//         Expr::OuterReferenceColumn(_, _) => expr,
//         Expr::Placeholder(_) => expr,
//         Expr::Exists { subquery, negated } => Expr::Exists {
//             subquery: std::sync::Arc::new(
//                 transform_coalesce_case(*subquery).into_plan(
//                     &datafusion_common::dfschema::DFSchema::try_from(
//                         datafusion_common::schema::DFSchemaMetadata::new(),
//                     ).unwrap(),
//                     &Default::default(),
//                 ).unwrap()
//             ),
//             negated,
//         },
//         Expr::InSubquery {
//             expr,
//             subquery,
//             negated,
//         } => Expr::InSubquery {
//             expr: Box::new(f(transform_coalesce_case(*expr))),
//             subquery,
//             negated,
//         },
//         Expr::ScalarSubquery(subquery) => Expr::ScalarSubquery(subquery),
//         Expr::Unnest(inner) => Expr::Unnest(Box::new(f(transform_coalesce_case(*inner)))),
//         Expr::GetIndexedField(get) => Expr::GetIndexedField(std::sync::Arc::new(
//             get.with_expr(Box::new(f(transform_coalesce_case(*get.expr)))),
//         )),
//         Expr::IsTrue(inner) => {
//             Expr::IsTrue(Box::new(f(transform_coalesce_case(*inner))))
//         }
//         Expr::IsNotTrue(inner) => {
//             Expr::IsNotTrue(Box::new(f(transform_coalesce_case(*inner))))
//         }
//         Expr::IsFalse(inner) => {
//             Expr::IsFalse(Box::new(f(transform_coalesce_case(*inner))))
//         }
//         Expr::IsNotFalse(inner) => {
//             Expr::IsNotFalse(Box::new(f(transform_coalesce_case(*inner))))
//         }
//         Expr::IsUnknown(inner) => {
//             Expr::IsUnknown(Box::new(f(transform_coalesce_case(*inner))))
//         }
//         Expr::IsNotUnknown(inner) => {
//             Expr::IsNotUnknown(Box::new(f(transform_coalesce_case(*inner))))
//         }
//         Expr::Wildcard { qualifier, .. } => Expr::Wildcard {
//             qualifier,
//             options: datafusion::logical_expr::WildcardOptions::default(),
//         },
//         Expr::QualifiedWildcard { qualifier, .. } => Expr::QualifiedWildcard {
//             qualifier,
//             options: datafusion::logical_expr::WildcardOptions::default(),
//         },
//         Expr::ApplyFunction { func, args, distinct, order_by } => Expr::ApplyFunction {
//             func,
//             args: args.into_iter().map(|e| f(transform_coalesce_case(e))).collect(),
//             distinct,
//             order_by,
//         },
//         Expr::RecursiveQuery(rc) => Expr::RecursiveQuery(std::sync::Arc::new(
//             datafusion::logical_expr::expr::RecursiveQuery {
//                 is_distinct: rc.is_distinct,
//                 top_level: Box::new(f(transform_coalesce_case(*rc.top_level))),
//                 first_level: Box::new(f(transform_coalesce_case(*rc.first_level))),
//                 next_level: Box::new(f(transform_coalesce_case(*rc.next_level))),
//             },
//         )),
//         Expr::NamedStructField { name, .. } => expr,
//         Expr::TryCast { expr, data_type, .. } => Expr::TryCast {
//             expr: Box::new(f(transform_coalesce_case(*expr))),
//             data_type,
//         },
//         Expr::Cast { expr, data_type, .. } => Expr::Cast {
//             expr: Box::new(f(transform_coalesce_case(*expr))),
//             data_type,
//         },
//         Expr::OuterGroupingSet(_) => expr,
//     }
// }

impl ScopedExpr {
    /// If this is an `Eval` node, return a reference to its scope.
    pub(crate) fn eval_scope(&self) -> Option<&DataScope> {
        match self {
            Self::Eval { scope, .. } => Some(scope),
            _ => None,
        }
    }

    /// Consume an `Eval(DatafusionExpr)` node and return its DataFusion logical expression.
    /// Returns `None` for non-`Eval` or `LeafEval::BatchPredicate` variants.
    pub(crate) fn into_df_eval_expr(self) -> Option<Expr> {
        match self {
            Self::Eval {
                eval: LeafEval::DatafusionExpr { logical_expr, .. },
                ..
            } => Some(logical_expr),
            _ => None,
        }
    }

    /// If this is an `Eval(DatafusionExpr)` node, return a reference to its DataFusion logical
    /// expression. Returns `None` for non-`Eval` or `BatchPredicate` variants.
    pub(crate) fn as_df_eval_expr_ref(&self) -> Option<&Expr> {
        match self {
            Self::Eval {
                eval: LeafEval::DatafusionExpr { logical_expr, .. },
                ..
            } => Some(logical_expr),
            _ => None,
        }
    }

    pub(crate) fn is_df_eval_expr(&self) -> bool {
        matches!(
            self,
            Self::Eval {
                eval: LeafEval::DatafusionExpr { .. },
                ..
            }
        )
    }
}

/// Build `regex_match(haystack)` with the pattern compiled once here rather than per batch
/// (DataFusion's `Operator::RegexMatch` recompiles a scalar pattern on every evaluation).
fn regex_match_expr(pattern: &Regex, haystack: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(RegexMatchFunc::new(
            pattern.clone(),
        ))),
        vec![haystack],
    ))
}

/// Extract mutable references to the DataFusion expr and type from two `PlannedOp`s
/// for type coercion. Returns `None` for fields that aren't accessible
/// (non-Eval/JoinAndEval nodes).
fn extract_coercion_parts<'a>(
    left: &'a mut PlannedOp,
    right: &'a mut PlannedOp,
) -> (
    Option<&'a mut Expr>,
    Option<&'a mut Expr>,
    Option<&'a mut ExprLogicalType>,
    Option<&'a mut ExprLogicalType>,
) {
    let left_expr = match &mut left.expr {
        ScopedExpr::Eval {
            eval: LeafEval::DatafusionExpr { logical_expr, .. },
            ..
        } => Some(logical_expr as &mut Expr),
        ScopedExpr::JoinAndEval {
            eval: LeafEval::DatafusionExpr { logical_expr, .. },
            ..
        } => Some(logical_expr as &mut Expr),
        _ => None,
    };
    let right_expr = match &mut right.expr {
        ScopedExpr::Eval {
            eval: LeafEval::DatafusionExpr { logical_expr, .. },
            ..
        } => Some(logical_expr as &mut Expr),
        ScopedExpr::JoinAndEval {
            eval: LeafEval::DatafusionExpr { logical_expr, .. },
            ..
        } => Some(logical_expr as &mut Expr),
        _ => None,
    };
    let left_type = Some(&mut left.expr_type);
    let right_type = Some(&mut right.expr_type);
    (left_expr, right_expr, left_type, right_type)
}

/// Escape LIKE-pattern special characters in a string by prefixing them with `\`.
fn escape_like_pattern(value: &str) -> String {
    let mut result = String::with_capacity(value.len());
    for ch in value.chars() {
        if ch == '%' || ch == '_' || ch == '\\' {
            result.push('\\');
        }
        result.push(ch);
    }
    result
}

/// Check if a `ScalarExpression` is a null literal.
fn is_null_literal(expr: &ScalarExpression) -> bool {
    matches!(
        expr,
        ScalarExpression::Static(StaticScalarExpression::Null(_))
    )
}

/// Check if a `PlannedOp` is a body column reference (Eval on root scope with `col("body")`
/// expression and AnyValue type).
fn is_body_planned_op(planned: &PlannedOp) -> bool {
    planned.expr_type == ExprLogicalType::AnyValue
        && matches!(
            &planned.expr,
            ScopedExpr::Eval {
                scope: DataScope::Record,
                eval: LeafEval::DatafusionExpr { logical_expr: Expr::Column(c), .. },
            } if c.name() == crate::consts::BODY_FIELD_NAME
        )
}

/// Check if a `PlannedOp` is a simple attribute value column reference.
///
/// Returns `true` if this is an attribute-scoped `Eval` with a simple `col("value")`
/// expression -- the pattern produced by `plan_scalar` for `attributes["key"]`.
///
/// Returns `false` if the attribute value has been used in arithmetic, function calls,
/// or other complex expressions that require the actual typed value column to be
/// materialized.
fn is_simple_attr_value_column(planned: &PlannedOp) -> bool {
    matches!(
        &planned.expr,
        ScopedExpr::Eval {
            scope: DataScope::Attribute(_, _, _),
            eval: LeafEval::DatafusionExpr { logical_expr: Expr::Column(c), .. },
        } if c.name() == VALUE_COLUMN_NAME
    )
}

/// Check if a `PlannedOp` is a `col("value")` reference (used in attribute-level pipelines
/// where `"value"` is a virtual column that must be resolved to a concrete typed column).
fn is_attr_value_column(planned: &PlannedOp) -> bool {
    matches!(
        &planned.expr,
        ScopedExpr::Eval {
            eval: LeafEval::DatafusionExpr { logical_expr: Expr::Column(c), .. },
            ..
        } if c.name() == crate::consts::VALUE_FIELD_NAME
    )
}

/// Rewrite a `PlannedOp`'s expression from `col("value")` to `col(field_name)` (e.g.,
/// `col("str")`, `col("int")`).
fn rewrite_attr_value_column(planned: &mut PlannedOp, field_name: &str) {
    if let ScopedExpr::Eval {
        eval:
            LeafEval::DatafusionExpr {
                logical_expr,
                physical_expr,
                projection,
                ..
            },
        ..
    } = &mut planned.expr
    {
        let new_expr = col(field_name);
        *logical_expr = new_expr.clone();
        *physical_expr = None; // reset lazy physical expr
        if let Ok(new_proj) = Projection::try_new(&new_expr) {
            *projection = new_proj;
        }

        // update the expr type based on the column
        planned.expr_type = match field_name {
            consts::ATTRIBUTE_STR => ExprLogicalType::String,
            consts::ATTRIBUTE_INT => ExprLogicalType::Int64,
            consts::ATTRIBUTE_DOUBLE => ExprLogicalType::Float64,
            consts::ATTRIBUTE_BOOL => ExprLogicalType::Boolean,
            _ => ExprLogicalType::AnyValue,
        };
    }
}

/// Rewrite a body `PlannedOp`'s expression from `col("body")` to
/// `col("body").field(field_name)`.
fn rewrite_body_expr(planned: &mut PlannedOp, field_name: &str) {
    use datafusion::functions::core::expr_ext::FieldAccessor;

    if let ScopedExpr::Eval {
        eval:
            LeafEval::DatafusionExpr {
                logical_expr,
                physical_expr,
                projection,
                ..
            },
        ..
    } = &mut planned.expr
    {
        let new_expr = col(crate::consts::BODY_FIELD_NAME).field(field_name);
        *logical_expr = new_expr.clone();
        *physical_expr = None; // reset lazy physical expr
        if let Ok(new_proj) = Projection::try_new(&new_expr) {
            *projection = new_proj;
        }

        // update the expr type based on the field
        planned.expr_type = match field_name {
            consts::ATTRIBUTE_STR => ExprLogicalType::String,
            consts::ATTRIBUTE_INT => ExprLogicalType::Int64,
            consts::ATTRIBUTE_DOUBLE => ExprLogicalType::Float64,
            consts::ATTRIBUTE_BOOL => ExprLogicalType::Boolean,
            _ => ExprLogicalType::AnyValue,
        };
    }
}

#[cfg(test)]
mod test {
    use std::sync::LazyLock;

    use super::*;

    use datafusion::common::cast::as_boolean_array;
    use datafusion::logical_expr::ColumnarValue;
    use datafusion::scalar::ScalarValue;
    use otel_arrow_contrib_data_engine_expressions::{
        EqualToLogicalExpression, GetRecordTypeScalarExpression, GreaterThanLogicalExpression,
        IntegerScalarExpression, NotLogicalExpression, QueryLocation, SourceScalarExpression,
        ValueAccessor,
    };
    use otel_arrow_dfe_pdata::proto::OtlpProtoMessage;
    use otel_arrow_dfe_pdata::proto::opentelemetry::common::v1::{AnyValue, KeyValue};
    use otel_arrow_dfe_pdata::proto::opentelemetry::logs::v1::LogRecord;
    use otel_arrow_dfe_pdata::testing::round_trip::{otlp_to_otap, to_logs_data};

    use crate::pipeline::expr::eval::EvalContext;
    use crate::pipeline::expr::{DataScope, ScopedExpr, ShortCircuitStrategy};
    use crate::pipeline::planner::{AttributesIdentifier, SignalContext};
    use crate::pipeline::state::ExecutionState;
    use crate::pipeline::{Pipeline, SignalKind};

    fn ql() -> QueryLocation {
        QueryLocation::new_fake()
    }

    fn make_column_expr(col_name: &str) -> ScalarExpression {
        ScalarExpression::Source(SourceScalarExpression::new(
            ql(),
            ValueAccessor::new_with_selectors(vec![ScalarExpression::Static(
                StaticScalarExpression::String(StringScalarExpression::new(ql(), col_name)),
            )]),
        ))
    }

    fn make_attr_expr(key: &str) -> ScalarExpression {
        ScalarExpression::Source(SourceScalarExpression::new(
            ql(),
            ValueAccessor::new_with_selectors(vec![
                ScalarExpression::Static(StaticScalarExpression::String(
                    StringScalarExpression::new(ql(), "attributes"),
                )),
                ScalarExpression::Static(StaticScalarExpression::String(
                    StringScalarExpression::new(ql(), key),
                )),
            ]),
        ))
    }

    fn make_int_literal(v: i64) -> ScalarExpression {
        ScalarExpression::Static(StaticScalarExpression::Integer(
            IntegerScalarExpression::new(ql(), v),
        ))
    }

    fn make_string_literal(s: &str) -> ScalarExpression {
        ScalarExpression::Static(StaticScalarExpression::String(StringScalarExpression::new(
            ql(),
            s,
        )))
    }

    fn make_expr_planner(
        attr_key_case_sensitive: bool,
        record_type: RecordType,
    ) -> ExprPlanner<'static> {
        static DEFAULT_NODE_BINDINGS: LazyLock<NodeBindings> = LazyLock::new(NodeBindings::default);
        ExprPlanner::new(attr_key_case_sensitive, record_type, &DEFAULT_NODE_BINDINGS)
    }

    /// Test OTAP batch: 3 log records with severity fields and attributes.
    fn test_otap() -> otel_arrow_dfe_pdata::OtapArrowRecords {
        let logs = to_logs_data(vec![
            LogRecord::build()
                .severity_text("WARN")
                .severity_number(13)
                .attributes(vec![KeyValue::new("x", AnyValue::new_string("a"))])
                .event_name("e1")
                .finish(),
            LogRecord::build()
                .severity_text("ERROR")
                .severity_number(17)
                .attributes(vec![KeyValue::new("x", AnyValue::new_string("b"))])
                .event_name("e2")
                .finish(),
            LogRecord::build()
                .severity_text("WARN")
                .severity_number(13)
                .attributes(vec![KeyValue::new("x", AnyValue::new_string("a"))])
                .event_name("e3")
                .finish(),
        ]);
        otlp_to_otap(&OtlpProtoMessage::Logs(logs))
    }

    #[test]
    fn test_plan_column_reference() {
        let planner = make_expr_planner(
            false,
            RecordType::Signal(SignalContext::Single(SignalKind::Logs)),
        );
        let expr = make_column_expr("severity_text");
        let planned = planner.plan_scalar(&expr, &[]).unwrap();

        // should produce an Eval with Root scope
        assert!(matches!(
            planned.expr,
            ScopedExpr::Eval {
                scope: DataScope::Record,
                ..
            }
        ));
        assert_eq!(planned.expr_type, ExprLogicalType::String);

        // execute and verify
        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let eval_ctx = EvalContext::new(&session_ctx, &exec_state);
        let mut op = planned.expr;
        let result = op.execute_as_value(&otap, &eval_ctx).unwrap().unwrap();
        assert_eq!(result.scope, DataScope::Record);

        // should have 3 string values
        match &result.values {
            ColumnarValue::Array(arr) => assert_eq!(arr.len(), 3),
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[test]
    fn test_plan_attribute_access() {
        let planner = make_expr_planner(false, RecordType::Signal(SignalContext::All));
        let expr = make_attr_expr("x");
        let planned = planner.plan_scalar(&expr, &[]).unwrap();

        assert!(matches!(
            planned.expr,
            ScopedExpr::Eval {
                scope: DataScope::Attribute(AttributesIdentifier::Record, _, _),
                ..
            }
        ));
        assert_eq!(planned.expr_type, ExprLogicalType::AnyValue);

        // execute and verify
        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let eval_ctx = EvalContext::new(&session_ctx, &exec_state);
        let mut op = planned.expr;
        let result = op.execute_as_value(&otap, &eval_ctx).unwrap().unwrap();
        assert!(matches!(
            result.scope,
            DataScope::Attribute(AttributesIdentifier::Record, _, _)
        ));
        // 3 attribute rows (one per log record, each has key "x")
        match &result.values {
            ColumnarValue::Array(arr) => assert_eq!(arr.len(), 3),
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[test]
    fn test_plan_static_literal() {
        let planner = make_expr_planner(false, RecordType::Signal(SignalContext::All));
        let expr = make_int_literal(42);
        let planned = planner.plan_scalar(&expr, &[]).unwrap();

        assert!(matches!(
            planned.expr,
            ScopedExpr::Eval {
                scope: DataScope::StaticScalar,
                ..
            }
        ));
        assert_eq!(planned.expr_type, ExprLogicalType::AnyInt);

        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let eval_ctx = EvalContext::new(&session_ctx, &exec_state);
        let mut op = planned.expr;
        let result = op.execute_as_value(&otap, &eval_ctx).unwrap().unwrap();
        match &result.values {
            ColumnarValue::Scalar(ScalarValue::Int64(Some(42))) => {}
            other => panic!("expected Int64(42), got {other:?}"),
        }
    }

    #[test]
    fn test_plan_same_scope_arithmetic() {
        use otel_arrow_contrib_data_engine_expressions::{
            BinaryMathematicalScalarExpression, MathScalarExpression,
        };

        let planner = make_expr_planner(
            false,
            RecordType::Signal(SignalContext::Single(SignalKind::Logs)),
        );
        let left = make_column_expr("severity_number");
        let right = make_int_literal(2);
        let binary = BinaryMathematicalScalarExpression::new(ql(), left, right);
        let expr = ScalarExpression::Math(MathScalarExpression::Add(binary));

        let planned = planner.plan_scalar(&expr, &[]).unwrap();

        // same scope (root + scalar) -> JoinAndEval with AnyValue arithmetic UDF
        assert!(matches!(planned.expr, ScopedExpr::JoinAndEval { .. }));

        // execute and verify: severity_numbers are [13, 17, 13], +2 = [15, 19, 15]
        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let eval_ctx = EvalContext::new(&session_ctx, &exec_state);
        let mut op = planned.expr;
        let result = op.execute_as_value(&otap, &eval_ctx).unwrap().unwrap();
        match &result.values {
            ColumnarValue::Array(arr) => {
                assert_eq!(arr.len(), 3);
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // Test 5: Cross-scope arithmetic -> JoinAndEval
    // -----------------------------------------------------------------------

    #[test]
    fn test_plan_cross_scope_arithmetic() {
        use otel_arrow_contrib_data_engine_expressions::{
            BinaryMathematicalScalarExpression, MathScalarExpression,
        };

        let planner = make_expr_planner(
            false,
            RecordType::Signal(SignalContext::Single(SignalKind::Logs)),
        );
        let left = make_column_expr("severity_number");
        let right = make_attr_expr("x");
        let binary = BinaryMathematicalScalarExpression::new(ql(), left, right);
        let expr = ScalarExpression::Math(MathScalarExpression::Add(binary));

        let planned = planner.plan_scalar(&expr, &[]).unwrap();

        // different scopes (root + attrs) -> JoinAndEval
        assert!(matches!(planned.expr, ScopedExpr::JoinAndEval { .. }));
    }

    #[test]
    fn test_plan_same_scope_comparison() {
        let planner = make_expr_planner(
            false,
            RecordType::Signal(SignalContext::Single(SignalKind::Logs)),
        );
        let left = make_column_expr("severity_text");
        let right = make_string_literal("WARN");

        let eq_expr = EqualToLogicalExpression::new(ql(), left, right, false);
        let logical = LogicalExpression::EqualTo(eq_expr);

        let op = planner.plan_logical(&logical, &[]).unwrap();

        // same scope (root + scalar) -> JoinAndEval
        assert!(matches!(op, ScopedExpr::JoinAndEval { .. }));

        // execute and verify: rows 0 and 2 have severity_text="WARN"
        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let eval_ctx = EvalContext::new(&session_ctx, &exec_state);
        let mut op = op;
        let result = op.execute_as_value(&otap, &eval_ctx).unwrap().unwrap();
        let bool_arr = as_boolean_array(match &result.values {
            ColumnarValue::Array(arr) => arr,
            other => panic!("expected array, got {other:?}"),
        })
        .unwrap();
        assert!(bool_arr.value(0));
        assert!(!bool_arr.value(1));
        assert!(bool_arr.value(2));
    }

    #[test]
    fn test_plan_and_two_root_predicates() {
        let planner = make_expr_planner(
            false,
            RecordType::Signal(SignalContext::Single(SignalKind::Logs)),
        );

        // severity_text == "WARN" AND severity_number > 10
        let left_eq = LogicalExpression::EqualTo(EqualToLogicalExpression::new(
            ql(),
            make_column_expr("severity_text"),
            make_string_literal("WARN"),
            false,
        ));
        let right_gt = LogicalExpression::GreaterThan(GreaterThanLogicalExpression::new(
            ql(),
            make_column_expr("severity_number"),
            make_int_literal(10),
        ));

        let and_expr = otel_arrow_contrib_data_engine_expressions::AndLogicalExpression::new(
            ql(),
            left_eq,
            right_gt,
        );
        let logical = LogicalExpression::And(and_expr);

        let op = planner.plan_logical(&logical, &[]).unwrap();

        // should be a Eval because they're a combinable source
        assert!(matches!(op, ScopedExpr::Eval { .. }));

        // execute and verify: all 3 rows have severity_number > 10 AND severity_text="WARN"
        // -> rows 0 and 2 pass (row 1 has severity_text="ERROR")
        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let mut op = op;
        let result = op
            .execute_as_value(&otap, &EvalContext::new(&session_ctx, &exec_state))
            .unwrap()
            .unwrap();
        let bool_arr = as_boolean_array(match &result.values {
            ColumnarValue::Array(arr) => arr,
            other => panic!("expected array, got {other:?}"),
        })
        .unwrap();
        assert!(bool_arr.value(0), "row 0 should pass");
        assert!(!bool_arr.value(1), "row 1 (ERROR) should not pass");
        assert!(bool_arr.value(2), "row 2 should pass");
    }

    #[test]
    fn test_plan_signal_type_check() {
        let planner = make_expr_planner(false, RecordType::Signal(SignalContext::All));

        let get_record_type =
            ScalarExpression::GetRecordType(GetRecordTypeScalarExpression::new(ql()));
        let type_name = make_string_literal("Log");
        let eq_expr = EqualToLogicalExpression::new(ql(), get_record_type, type_name, false);
        let logical = LogicalExpression::EqualTo(eq_expr);

        let op = planner.plan_logical(&logical, &[]).unwrap();

        // should produce an Eval(BatchPredicate)
        assert!(matches!(
            op,
            ScopedExpr::Eval {
                eval: LeafEval::BatchEval(_),
                ..
            }
        ));

        // on a logs batch -> true scalar
        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let mut op = op;
        let result = op
            .execute_as_value(&otap, &EvalContext::new(&session_ctx, &exec_state))
            .unwrap()
            .unwrap();
        match &result.values {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => {}
            other => panic!("expected true scalar, got {other:?}"),
        }
    }

    #[test]
    fn test_plan_scalar_logical() {
        let planner = make_expr_planner(
            false,
            RecordType::Signal(SignalContext::Single(SignalKind::Logs)),
        );

        // Logical(severity_text == "WARN") as a scalar expression
        let inner = LogicalExpression::EqualTo(EqualToLogicalExpression::new(
            ql(),
            make_column_expr("severity_text"),
            make_string_literal("WARN"),
            false,
        ));
        let expr = ScalarExpression::Logical(Box::new(inner));

        let planned = planner.plan_scalar(&expr, &[]).unwrap();
        assert_eq!(planned.expr_type, ExprLogicalType::Boolean);

        // execute and verify it produces a boolean result
        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let eval_ctx = EvalContext::new(&session_ctx, &exec_state);
        let mut op = planned.expr;
        let result = op.execute_as_value(&otap, &eval_ctx).unwrap().unwrap();

        // the value should be a boolean array
        let bool_arr = as_boolean_array(match &result.values {
            ColumnarValue::Array(arr) => arr,
            other => panic!("expected array, got {other:?}"),
        })
        .unwrap();
        assert!(bool_arr.value(0));
        assert!(!bool_arr.value(1));
        assert!(bool_arr.value(2));
    }

    #[test]
    fn test_plan_not() {
        let planner = make_expr_planner(
            false,
            RecordType::Signal(SignalContext::Single(SignalKind::Logs)),
        );

        let inner = LogicalExpression::EqualTo(EqualToLogicalExpression::new(
            ql(),
            make_column_expr("severity_text"),
            make_string_literal("WARN"),
            false,
        ));
        let not_expr = NotLogicalExpression::new(ql(), inner);
        let logical = LogicalExpression::Not(not_expr);

        let op = planner.plan_logical(&logical, &[]).unwrap();
        // should be eval b/c it's a combinable source
        assert!(matches!(op, ScopedExpr::Eval { .. }));

        // execute: NOT(WARN) should match row 1 (ERROR)
        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let mut op = op;
        let result = op
            .execute_as_value(&otap, &EvalContext::new(&session_ctx, &exec_state))
            .unwrap()
            .unwrap();
        let bool_arr = as_boolean_array(match &result.values {
            ColumnarValue::Array(arr) => arr,
            other => panic!("expected array, got {other:?}"),
        })
        .unwrap();
        assert!(!bool_arr.value(0), "0 in negated set");
        assert!(bool_arr.value(1), "1 not in negated set");
        assert!(!bool_arr.value(2), "2 in negated set");
    }

    #[test]
    fn test_plan_fused_attr_eq_string() {
        let planner = make_expr_planner(false, RecordType::Signal(SignalContext::All));

        // attributes["x"] == "a"
        let attr_expr = make_attr_expr("x");
        let literal_expr = make_string_literal("a");
        let eq_expr = EqualToLogicalExpression::new(ql(), attr_expr, literal_expr, false);
        let logical = LogicalExpression::EqualTo(eq_expr);

        let op = planner.plan_logical(&logical, &[]).unwrap();

        // Should produce an Eval with AttributesUnfiltered scope (fused optimization)
        assert!(matches!(
            op,
            ScopedExpr::Eval {
                scope: DataScope::AttributesAll(AttributesIdentifier::Record),
                ..
            }
        ));

        // Execute and verify: rows 0 and 2 have x="a", row 1 has x="b"
        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let mut op = op;
        let result = op
            .execute_as_value(&otap, &EvalContext::new(&session_ctx, &exec_state))
            .unwrap()
            .unwrap();
        let bool_arr = as_boolean_array(match &result.values {
            ColumnarValue::Array(arr) => arr,
            other => panic!("expected array, got {other:?}"),
        })
        .unwrap();
        assert!(bool_arr.value(0), "row 0 (x=a) should pass");
        assert!(!bool_arr.value(1), "row 1 (x=b) should not pass");
        assert!(bool_arr.value(2), "row 2 (x=a) should pass");
    }
    #[test]
    fn test_plan_fused_attr_eq_literal_on_left() {
        let planner = make_expr_planner(false, RecordType::Signal(SignalContext::All));

        // "a" == attributes["x"] (literal on left)
        let literal_expr = make_string_literal("a");
        let attr_expr = make_attr_expr("x");
        let eq_expr = EqualToLogicalExpression::new(ql(), literal_expr, attr_expr, false);
        let logical = LogicalExpression::EqualTo(eq_expr);

        let op = planner.plan_logical(&logical, &[]).unwrap();

        // Should still produce fused optimization
        assert!(matches!(
            op,
            ScopedExpr::Eval {
                scope: DataScope::AttributesAll(AttributesIdentifier::Record),
                ..
            }
        ));

        // Execute and verify
        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let mut op = op;
        let result = op
            .execute_as_value(&otap, &EvalContext::new(&session_ctx, &exec_state))
            .unwrap()
            .unwrap();
        let bool_arr = as_boolean_array(match &result.values {
            ColumnarValue::Array(arr) => arr,
            other => panic!("expected array, got {other:?}"),
        })
        .unwrap();
        assert!(bool_arr.value(0), "row 0 should pass");
        assert!(!bool_arr.value(1), "row 1 should not pass");
        assert!(bool_arr.value(2), "row 2 should pass");
    }

    #[test]
    fn test_plan_fused_attr_gt_integer() {
        use otel_arrow_contrib_data_engine_expressions::GreaterThanLogicalExpression;

        // Test batch with integer attributes
        let logs = to_logs_data(vec![
            LogRecord::build()
                .severity_text("INFO")
                .attributes(vec![KeyValue::new("count", AnyValue::new_int(10))])
                .finish(),
            LogRecord::build()
                .severity_text("INFO")
                .attributes(vec![KeyValue::new("count", AnyValue::new_int(5))])
                .finish(),
            LogRecord::build()
                .severity_text("INFO")
                .attributes(vec![KeyValue::new("count", AnyValue::new_int(20))])
                .finish(),
        ]);
        let otap = otlp_to_otap(&OtlpProtoMessage::Logs(logs));

        let planner = make_expr_planner(false, RecordType::Signal(SignalContext::All));

        // attributes["count"] > 7
        let attr_expr = make_attr_expr("count");
        let literal_expr = make_int_literal(7);
        let gt_expr = GreaterThanLogicalExpression::new(ql(), attr_expr, literal_expr);
        let logical = LogicalExpression::GreaterThan(gt_expr);

        let op = planner.plan_logical(&logical, &[]).unwrap();

        // Should produce fused optimization
        assert!(matches!(
            op,
            ScopedExpr::Eval {
                scope: DataScope::AttributesAll(AttributesIdentifier::Record),
                ..
            }
        ));

        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let mut op = op;
        let result = op
            .execute_as_value(&otap, &EvalContext::new(&session_ctx, &exec_state))
            .unwrap()
            .unwrap();
        let bool_arr = as_boolean_array(match &result.values {
            ColumnarValue::Array(arr) => arr,
            other => panic!("expected array, got {other:?}"),
        })
        .unwrap();
        assert!(bool_arr.value(0), "row 0 (count=10 > 7) should pass");
        assert!(!bool_arr.value(1), "row 1 (count=5 < 7) should not pass");
        assert!(bool_arr.value(2), "row 2 (count=20 > 7) should pass");
    }

    #[test]
    fn test_plan_fused_attr_two_attrs_combined_with_and() {
        // attributes["x"] == "a" AND attributes["x"] == "a" (same key, same value)
        // Same-scope fused evals are combined into a JoinAndEval with And short-circuit

        let planner = make_expr_planner(false, RecordType::Signal(SignalContext::All));

        let left = LogicalExpression::EqualTo(EqualToLogicalExpression::new(
            ql(),
            make_attr_expr("x"),
            make_string_literal("a"),
            false,
        ));
        let right = LogicalExpression::EqualTo(EqualToLogicalExpression::new(
            ql(),
            make_attr_expr("x"),
            make_string_literal("a"),
            false,
        ));

        let and_expr = otel_arrow_contrib_data_engine_expressions::AndLogicalExpression::new(
            ql(),
            left,
            right,
        );
        let logical = LogicalExpression::And(and_expr);

        let op = planner.plan_logical(&logical, &[]).unwrap();

        // Should be JoinAndEval with And short-circuit (not BitmapAnd)
        assert!(matches!(op, ScopedExpr::JoinAndEval { .. }));
        if let ScopedExpr::JoinAndEval { short_circuit, .. } = &op {
            assert_eq!(*short_circuit, Some(ShortCircuitStrategy::And));
        }

        let otap = test_otap();
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let mut op = op;
        let result = op
            .execute_as_value(&otap, &EvalContext::new(&session_ctx, &exec_state))
            .unwrap()
            .unwrap();
        let bool_arr = as_boolean_array(match &result.values {
            ColumnarValue::Array(arr) => arr,
            other => panic!("expected array, got {other:?}"),
        })
        .unwrap();
        assert!(bool_arr.value(0), "row 0 should pass");
        assert!(!bool_arr.value(1), "row 1 should not pass");
        assert!(bool_arr.value(2), "row 2 should pass");
    }

    #[test]
    fn test_plan_no_fused_for_attr_plus_arithmetic() {
        // attributes["x"] + 2 > 5 should NOT use fused path (attribute in arithmetic)
        // But just attributes["x"] > 5 SHOULD use fused path

        use otel_arrow_contrib_data_engine_expressions::{
            BinaryMathematicalScalarExpression, GreaterThanLogicalExpression, MathScalarExpression,
        };

        let logs = to_logs_data(vec![
            LogRecord::build()
                .severity_text("INFO")
                .attributes(vec![KeyValue::new("num", AnyValue::new_int(10))])
                .finish(),
        ]);
        let otap = otlp_to_otap(&OtlpProtoMessage::Logs(logs));

        let planner = make_expr_planner(false, RecordType::Signal(SignalContext::All));

        // attributes["num"] + 2 > 5
        let attr_expr = make_attr_expr("num");
        let two = make_int_literal(2);
        let add_expr = BinaryMathematicalScalarExpression::new(ql(), attr_expr, two);
        let math_expr = ScalarExpression::Math(MathScalarExpression::Add(add_expr));

        let gt_expr = GreaterThanLogicalExpression::new(ql(), math_expr, make_int_literal(5));
        let logical = LogicalExpression::GreaterThan(gt_expr);

        let op = planner.plan_logical(&logical, &[]).unwrap();

        // Should NOT be fused (math on attribute requires value materialization)
        // The left side is JoinAndEval or Eval with Attributes scope
        // but NOT AttributesUnfiltered
        let is_fused = matches!(
            &op,
            ScopedExpr::Eval {
                scope: DataScope::AttributesAll(_),
                ..
            }
        );
        assert!(
            !is_fused,
            "arithmetic on attribute should not use fused path"
        );

        // Still should execute correctly
        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let mut op = op;
        let result = op
            .execute_as_value(&otap, &EvalContext::new(&session_ctx, &exec_state))
            .unwrap()
            .unwrap();

        // 10 + 2 = 12 > 5 -> should pass
        match &result.values {
            ColumnarValue::Array(arr) => {
                let bool_arr = as_boolean_array(arr).unwrap();
                assert!(bool_arr.value(0), "row 0 should pass");
            }
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => {} // scalar true also acceptable
            other => panic!("expected boolean result, got {other:?}"),
        }
    }

    /// Scenario: cross-scope AND (root field AND attribute predicate) produces
    /// a JoinAndEval with ShortCircuitStrategy::And.
    /// Guarantees: the planner assigns And short-circuit strategy to cross-scope
    /// AND expressions so the evaluator can skip the right child and join when
    /// the left child is all-false.
    #[test]
    fn test_plan_cross_scope_and_has_short_circuit_strategy() {
        let planner = make_expr_planner(
            true,
            RecordType::Signal(SignalContext::Single(SignalKind::Logs)),
        );

        // severity_text == "WARN" AND attributes["x"] == "a"
        // Root scope vs Attribute scope -> cross-scope -> JoinAndEval
        let left_eq = LogicalExpression::EqualTo(EqualToLogicalExpression::new(
            ql(),
            make_column_expr("severity_text"),
            make_string_literal("WARN"),
            false,
        ));
        let right_eq = LogicalExpression::EqualTo(EqualToLogicalExpression::new(
            ql(),
            make_attr_expr("x"),
            make_string_literal("a"),
            false,
        ));

        let and_expr = otel_arrow_contrib_data_engine_expressions::AndLogicalExpression::new(
            ql(),
            left_eq,
            right_eq,
        );
        let logical = LogicalExpression::And(and_expr);
        let op = planner.plan_logical(&logical, &[]).unwrap();

        match &op {
            ScopedExpr::JoinAndEval { short_circuit, .. } => {
                assert_eq!(
                    *short_circuit,
                    Some(ShortCircuitStrategy::And),
                    "cross-scope AND should have And short-circuit strategy"
                );
            }
            other => panic!("expected JoinAndEval, got {other:?}"),
        }
    }

    /// Scenario: cross-scope OR (root field OR attribute predicate) produces
    /// a JoinAndEval with ShortCircuitStrategy::Or.
    /// Guarantees: the planner assigns Or short-circuit strategy to cross-scope
    /// OR expressions so the evaluator can skip the right child and join when
    /// the left child is all-true.
    #[test]
    fn test_plan_cross_scope_or_has_short_circuit_strategy() {
        let planner = make_expr_planner(
            true,
            RecordType::Signal(SignalContext::Single(SignalKind::Logs)),
        );

        // severity_text == "WARN" OR attributes["x"] == "a"
        // Root scope vs Attribute scope -> cross-scope -> JoinAndEval
        let left_eq = LogicalExpression::EqualTo(EqualToLogicalExpression::new(
            ql(),
            make_column_expr("severity_text"),
            make_string_literal("WARN"),
            false,
        ));
        let right_eq = LogicalExpression::EqualTo(EqualToLogicalExpression::new(
            ql(),
            make_attr_expr("x"),
            make_string_literal("a"),
            false,
        ));

        let or_expr = otel_arrow_contrib_data_engine_expressions::OrLogicalExpression::new(
            ql(),
            left_eq,
            right_eq,
        );
        let logical = LogicalExpression::Or(or_expr);
        let op = planner.plan_logical(&logical, &[]).unwrap();

        match &op {
            ScopedExpr::JoinAndEval { short_circuit, .. } => {
                assert_eq!(
                    *short_circuit,
                    Some(ShortCircuitStrategy::Or),
                    "cross-scope OR should have Or short-circuit strategy"
                );
            }
            other => panic!("expected JoinAndEval, got {other:?}"),
        }
    }

    /// Scenario: cross-scope arithmetic (root + attribute) produces a JoinAndEval
    /// with no short-circuit strategy.
    /// Guarantees: non-logical cross-scope expressions do not receive a short-circuit
    /// strategy, preventing incorrect early termination of arithmetic evaluation.
    #[test]
    fn test_plan_cross_scope_arithmetic_no_short_circuit_strategy() {
        use otel_arrow_contrib_data_engine_expressions::{
            BinaryMathematicalScalarExpression, MathScalarExpression,
        };

        let planner = make_expr_planner(
            true,
            RecordType::Signal(SignalContext::Single(SignalKind::Logs)),
        );

        // severity_number + attributes["x"]
        let binary = BinaryMathematicalScalarExpression::new(
            ql(),
            make_column_expr("severity_number"),
            make_attr_expr("x"),
        );
        let math_expr = ScalarExpression::Math(MathScalarExpression::Add(binary));

        let planned = planner.plan_scalar(&math_expr, &[]).unwrap();

        match &planned.expr {
            ScopedExpr::JoinAndEval { short_circuit, .. } => {
                assert_eq!(
                    *short_circuit, None,
                    "cross-scope arithmetic should have no short-circuit strategy"
                );
            }
            other => panic!("expected JoinAndEval, got {other:?}"),
        }
    }
}
