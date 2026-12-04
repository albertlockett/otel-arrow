// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Standalone expression planning.
//!
//! The pipeline planner compiles a whole query into executable stages and buries the planned
//! [`ScopedExpr`] trees inside them. Callers who only want the planned tree for a single
//! expression -- to inspect it, rewrite it, or evaluate it directly -- would otherwise have to
//! drive the planner internals themselves.
//!
//! This module exposes that single step: given a parsed expression and a signal context, plan
//! it to a [`ScopedExpr`] and hand it back. Parsers return the expression AST together with any
//! [`PipelineFunction`] definitions it references, so both are passed in; this module does not
//! parse.
//!
//! Two kinds of expression are supported, mirroring the two planner entry points:
//!
//! - [`plan_logical_expression`] for boolean predicates (`where`-clause style), which produce
//!   boolean trees including `BitmapAnd`/`BitmapOr`/`BitmapNot`.
//! - [`plan_scalar_expression`] for value expressions (an attribute lookup, arithmetic, a
//!   function call).
//!
//! [`build_session_context`] builds a DataFusion session context configured the same way the
//! pipeline uses, so a caller can construct an
//! [`EvalContext`](crate::pipeline::expr::eval::EvalContext) and evaluate the planned tree.

use datafusion::prelude::SessionContext;
use otel_arrow_contrib_data_engine_expressions::{
    LogicalExpression, PipelineFunction, ScalarExpression,
};
use otel_arrow_dfe_engine::pdata_context::NodeBindings;

use crate::error::Result;
use crate::pipeline::Pipeline;
use crate::pipeline::expr::ScopedExpr;
use crate::pipeline::expr::planner::ExprPlanner;
use crate::pipeline::planner::{RecordType, SignalContext};

/// Options that control how an expression is planned.
///
/// Defaults match how the pipeline plans a signal query with case-sensitive attribute keys and
/// default node bindings, so most callers can use [`PlanOptions::default`].
#[derive(Debug, Clone)]
pub struct PlanOptions {
    /// Which signal types the expression is planned for (logs, metrics, traces, or all).
    pub signal_context: SignalContext,

    /// Whether attribute key matching is case-sensitive. Defaults to `true`.
    pub attr_key_case_sensitive: bool,

    /// Context bindings associated with the component that would evaluate the expression.
    /// Defaults to [`NodeBindings::default`].
    pub node_bindings: NodeBindings,
}

impl Default for PlanOptions {
    fn default() -> Self {
        Self {
            signal_context: SignalContext::All,
            attr_key_case_sensitive: true,
            node_bindings: NodeBindings::default(),
        }
    }
}

/// Plans a boolean predicate into a [`ScopedExpr`].
///
/// Use this for `where`-clause style expressions. The result is a boolean-producing tree that
/// may contain `BitmapAnd`/`BitmapOr`/`BitmapNot` nodes.
///
/// `functions` must contain any [`PipelineFunction`] the expression references; parsers return
/// these alongside the expression AST.
///
/// # Errors
///
/// Returns an error if the expression cannot be planned for the given signal context (for
/// example, it references an unknown field).
pub fn plan_logical_expression(
    expr: &LogicalExpression,
    functions: &[PipelineFunction],
    options: &PlanOptions,
) -> Result<ScopedExpr> {
    planner(options).plan_logical(expr, functions)
}

/// Plans a value expression into a [`ScopedExpr`].
///
/// Use this for expressions that produce a value: an attribute lookup, arithmetic, a function
/// call, and so on.
///
/// `functions` must contain any [`PipelineFunction`] the expression references; parsers return
/// these alongside the expression AST.
///
/// # Errors
///
/// Returns an error if the expression cannot be planned for the given signal context.
pub fn plan_scalar_expression(
    expr: &ScalarExpression,
    functions: &[PipelineFunction],
    options: &PlanOptions,
) -> Result<ScopedExpr> {
    Ok(planner(options).plan_scalar(expr, functions)?.expr)
}

/// Builds a DataFusion [`SessionContext`] configured the way the pipeline configures it.
///
/// Pair this with an [`ExecutionState`](crate::pipeline::state::ExecutionState) to construct an
/// [`EvalContext`](crate::pipeline::expr::eval::EvalContext) for evaluating a planned
/// [`ScopedExpr`].
#[must_use]
pub fn build_session_context() -> SessionContext {
    Pipeline::create_session_context()
}

/// Builds an [`ExprPlanner`] from the given options.
fn planner(options: &PlanOptions) -> ExprPlanner<'_> {
    ExprPlanner::new(
        options.attr_key_case_sensitive,
        RecordType::Signal(options.signal_context.clone()),
        &options.node_bindings,
    )
}

#[cfg(test)]
mod tests {
    use datafusion::logical_expr::ColumnarValue;
    use otel_arrow_dfe_pdata::proto::OtlpProtoMessage;
    use otel_arrow_dfe_pdata::proto::opentelemetry::common::v1::InstrumentationScope;
    use otel_arrow_dfe_pdata::proto::opentelemetry::logs::v1::{
        LogRecord, LogsData, ResourceLogs, ScopeLogs,
    };
    use otel_arrow_dfe_pdata::proto::opentelemetry::resource::v1::Resource;
    use otel_arrow_dfe_pdata::testing::round_trip::otlp_to_otap;
    use otel_arrow_dfe_query_engine_languages::opl::parser::OplParser;

    use super::{PlanOptions, build_session_context, plan_scalar_expression};
    use crate::parser::default_parser_options;
    use crate::pipeline::expr::eval::EvalContext;
    use crate::pipeline::state::ExecutionState;
    use crate::pipeline::{SignalContext, SignalKind};

    /// Builds a two-record logs batch with severity numbers 13 and 17.
    fn logs_batch() -> otel_arrow_dfe_pdata::OtapArrowRecords {
        otlp_to_otap(&OtlpProtoMessage::Logs(LogsData::new(vec![
            ResourceLogs::new(
                Resource::default(),
                vec![ScopeLogs::new(
                    InstrumentationScope::default(),
                    vec![
                        LogRecord::build().severity_number(13).finish(),
                        LogRecord::build().severity_number(17).finish(),
                    ],
                )],
            ),
        ])))
    }

    /// Scenario: plan a scalar OPL expression through the public `plan_scalar_expression`
    /// entry point and evaluate the resulting tree against a logs batch.
    /// Guarantees: the public planning + evaluation surface produces the same per-row values
    /// the engine would compute, so external tools can plan and run an expression without
    /// reaching into planner internals.
    #[test]
    fn plan_and_evaluate_scalar_expression() {
        let batch = logs_batch();

        let (scalar_expr, functions) =
            OplParser::parse_expr_with_options("severity_number", default_parser_options())
                .unwrap();

        let options = PlanOptions {
            signal_context: SignalContext::Single(SignalKind::Logs),
            ..Default::default()
        };
        let mut planned = plan_scalar_expression(&scalar_expr, &functions, &options).unwrap();

        let session_ctx = build_session_context();
        let exec_state = ExecutionState::default();
        let eval_ctx = EvalContext::new(&session_ctx, &exec_state);

        let value = planned
            .execute_as_value(&batch, &eval_ctx)
            .unwrap()
            .expect("expected a value");

        let ColumnarValue::Array(array) = value.values else {
            panic!("expected an array result");
        };
        let severities = arrow::compute::cast(&array, &arrow::datatypes::DataType::Int32)
            .expect("severity_number should cast to Int32");
        let severities = severities
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .expect("expected Int32 severity_number column");

        assert_eq!(severities.len(), 2);
        assert_eq!(severities.value(0), 13);
        assert_eq!(severities.value(1), 17);
    }
}
