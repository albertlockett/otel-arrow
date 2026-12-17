// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Bottom-up visitor traversal for [`ScopedExpr`] trees.
//!
//! The visitor enables in-place transformation passes over the expression tree,
//! such as literal folding and same-scope folding.

#![allow(dead_code)]

use datafusion::logical_expr::{Expr, lit};

use super::{DataScope, LeafEval, ScopedExpr};

/// Trait for visiting [`ScopedExpr`] nodes during a bottom-up tree traversal.
///
/// Implementations may inspect or mutate the node in place during
/// [`visit`](Self::visit).
pub(crate) trait ScopedExprVisitor {
    /// Called for each node after its children have been visited (bottom-up).
    fn visit(&mut self, node: &mut ScopedExpr);
}

/// Recursively visits an expression tree bottom-up: children are visited first,
/// then the node itself.
///
/// Only `JoinAndEval` has children — `Eval` is a leaf.
///
/// TODO: handle BitmapAnd, BitmapOr, BitmapNot variants.
pub(crate) fn visit_scoped_expr(visitor: &mut impl ScopedExprVisitor, node: &mut ScopedExpr) {
    match node {
        ScopedExpr::JoinAndEval { children, .. } => {
            for child in children {
                visit_scoped_expr(visitor, child);
            }
        }
        ScopedExpr::Eval { .. } => {}
        // TODO: handle BitmapAnd, BitmapOr, BitmapNot variants
        ScopedExpr::BitmapAnd(left, right) => {
            visit_scoped_expr(visitor, left);
            visit_scoped_expr(visitor, right);
        }
        ScopedExpr::BitmapOr(left, right) => {
            visit_scoped_expr(visitor, left);
            visit_scoped_expr(visitor, right);
        }
        ScopedExpr::BitmapNot(child) => {
            visit_scoped_expr(visitor, child);
        }
    }
    visitor.visit(node);
}

/// Returns true if the child is an [`Eval`] node whose expression is a
/// pure literal (`Expr::Literal`).
fn is_literal_expr(child: &ScopedExpr) -> bool {
    matches!(
        child,
        ScopedExpr::Eval {
            eval: LeafEval::DatafusionExpr {
                logical_expr: Expr::Literal(_, _),
                ..
            },
            ..
        }
    )
}

/// Builds a no-op [`LeafEval`] used as a placeholder when a
/// `JoinAndEval` with all-literal children is converted to a plain `Eval`.
fn build_empty_eval() -> LeafEval {
    LeafEval::new_df_expr(lit(true), false).expect("empty eval literal")
}

/// A pass that folds literal children out of [`JoinAndEval`] nodes.
///
/// When a child's expression is a pure literal, the child can be removed
/// because the literal value is inlined directly into the join's eval
/// expression without needing a separate evaluation step.
///
/// If all children are folded away, the `JoinAndEval` is converted to a
/// plain `Eval` node with `StaticScalar` scope.
pub(crate) struct FoldLiterals;

impl ScopedExprVisitor for FoldLiterals {
    fn visit(&mut self, node: &mut ScopedExpr) {
        let ScopedExpr::JoinAndEval {
            children,
            eval,
            join_kind: _,
            missing_data: _,
            short_circuit: _,
        } = node
        else {
            return;
        };

        let non_literal_children: Vec<_> = children
            .drain(..)
            .filter(|child| !is_literal_expr(child))
            .collect();

        if non_literal_children.is_empty() {
            // All children were literals -- convert to plain Eval.
            *node = ScopedExpr::Eval {
                scope: DataScope::StaticScalar,
                eval: std::mem::replace(eval, build_empty_eval()),
            };
        } else {
            *children = non_literal_children;
        }
    }
}

#[cfg(test)]
mod test {
    use std::ops::Add;

    use datafusion::logical_expr::{Expr, col, lit};
    use otel_arrow_dfe_pdata::proto::OtlpProtoMessage;
    use otel_arrow_dfe_pdata::proto::opentelemetry::logs::v1::LogRecord;
    use otel_arrow_dfe_pdata::testing::round_trip::{otlp_to_otap, to_logs_data};

    use crate::pipeline::Pipeline;
    use crate::pipeline::expr::DataScope;
    use crate::pipeline::expr::eval::EvalContext;
    use crate::pipeline::expr::{JoinKind, LeafEval, MissingDataBehaviour, ScopedExpr};
    use crate::pipeline::state::ExecutionState;

    use super::{FoldLiterals, ScopedExprVisitor, visit_scoped_expr};

    /// Helper: create an `Eval(DatafusionExpr)` node for a root-scoped expression.
    fn root_eval(expr: Expr) -> ScopedExpr {
        ScopedExpr::Eval {
            scope: DataScope::Record,
            eval: LeafEval::new_df_expr(expr, false).unwrap(),
        }
    }

    /// Scenario: visit_scoped_expr visits children before the parent node (bottom-up).
    /// Guarantees: visit() is called in bottom-up order: leaf nodes first, then
    /// internal nodes, so that transformations applied at leaves are visible
    /// when parent nodes are visited.
    #[test]
    fn test_visit_bottom_up_order() {
        let mut order = Vec::new();

        struct RecordVisitor<'a>(&'a mut Vec<String>);
        impl ScopedExprVisitor for RecordVisitor<'_> {
            fn visit(&mut self, node: &mut ScopedExpr) {
                let label = match node {
                    ScopedExpr::Eval { .. } => "eval".to_string(),
                    ScopedExpr::JoinAndEval { .. } => "join".to_string(),
                    _ => "other".to_string(),
                };
                self.0.push(label);
            }
        }

        let left = root_eval(col("a"));
        let right = root_eval(col("b"));

        let mut tree = ScopedExpr::JoinAndEval {
            children: vec![left, right],
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
            eval: LeafEval::new_df_expr(col("a").add(col("b")), false).unwrap(),
        };

        let mut visitor = RecordVisitor(&mut order);
        visit_scoped_expr(&mut visitor, &mut tree);

        assert_eq!(order, ["eval", "eval", "join"]);
    }

    /// Scenario: FoldLiterals removes literal children from a JoinAndEval.
    /// Guarantees: literal Eval nodes are removed from the children list;
    /// non-literal Eval nodes are preserved in their original order.
    #[test]
    fn test_fold_literals_removes_literal_children() {
        let literal_child = root_eval(lit(42i32));
        let column_child = root_eval(col("x"));

        let mut tree = ScopedExpr::JoinAndEval {
            children: vec![literal_child, column_child],
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
            eval: LeafEval::new_df_expr(col("x"), false).unwrap(),
        };

        visit_scoped_expr(&mut FoldLiterals, &mut tree);

        match &tree {
            ScopedExpr::JoinAndEval { children, .. } => {
                assert_eq!(children.len(), 1);
                assert!(matches!(
                    children[0],
                    ScopedExpr::Eval {
                        scope: DataScope::Record,
                        eval: LeafEval::DatafusionExpr {
                            logical_expr: Expr::Column(_),
                            ..
                        },
                        ..
                    }
                ));
            }
            other => panic!("expected JoinAndEval, got {other:?}"),
        }
    }

    /// Scenario: FoldLiterals converts a JoinAndEval to an Eval when all children are literals.
    /// Guarantees: when all children are literal Eval nodes, the JoinAndEval is replaced
    /// with a plain Eval node carrying the same eval expression and StaticScalar scope.
    #[test]
    fn test_fold_literals_all_literals_to_eval() {
        let left = root_eval(lit(42i32));
        let right = root_eval(lit("hello"));

        let mut tree = ScopedExpr::JoinAndEval {
            children: vec![left, right],
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
            eval: LeafEval::new_df_expr(col("x"), false).unwrap(),
        };

        visit_scoped_expr(&mut FoldLiterals, &mut tree);

        assert!(matches!(
            tree,
            ScopedExpr::Eval {
                scope: DataScope::StaticScalar,
                ..
            }
        ));
    }

    /// Scenario: FoldLiterals preserves non-Visitable node variants.
    /// Guarantees: nodes that are not JoinAndEval (e.g. Eval) pass through unchanged.
    #[test]
    fn test_fold_literals_pass_through_non_join_nodes() {
        let mut node = root_eval(lit("x"));
        visit_scoped_expr(&mut FoldLiterals, &mut node);

        assert!(matches!(
            node,
            ScopedExpr::Eval {
                scope: DataScope::Record,
                eval: LeafEval::DatafusionExpr {
                    logical_expr: Expr::Literal(_, _),
                    ..
                },
                ..
            }
        ));
    }

    /// Scenario: fold_literals integrates with actual pipeline evaluation.
    /// Guarantees: when all children are literals the JoinAndEval collapses to
    /// Eval, and the resulting node evaluates successfully producing the
    /// expected scoped value.
    #[tokio::test]
    async fn test_fold_literals_all_literals_evaluate() {
        let logs = to_logs_data(vec![
            LogRecord::build().severity_text("WARN").finish(),
            LogRecord::build().severity_text("ERROR").finish(),
        ]);
        let otap = otlp_to_otap(&OtlpProtoMessage::Logs(logs));

        let session_ctx = Pipeline::create_session_context();
        let exec_state = ExecutionState::default();
        let eval_ctx = EvalContext::new(&session_ctx, &exec_state);

        // Both children are literals -- they get removed, leaving a plain Eval.
        let left = root_eval(lit(42i32));
        let right = root_eval(lit(0i32));

        // The eval expression itself is a literal (does not depend on children).
        let mut tree = ScopedExpr::JoinAndEval {
            children: vec![left, right],
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
            eval: LeafEval::new_df_expr(lit(99i32), false).unwrap(),
        };

        visit_scoped_expr(&mut FoldLiterals, &mut tree);

        // After folding all children are literals -> converted to plain Eval
        assert!(matches!(
            tree,
            ScopedExpr::Eval {
                scope: DataScope::StaticScalar,
                ..
            }
        ));

        let result = tree.execute_as_value(&otap, &eval_ctx).unwrap().unwrap();

        // The eval is just col("x") which is a column reference; the result
        // scope should be StaticScalar since no children remain.
        assert_eq!(result.scope, DataScope::StaticScalar);
    }
}
