// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Bottom-up visitor traversal for [`ScopedExpr`] trees.
//!
//! The visitor enables in-place transformation passes over the expression tree,
//! such as literal folding and same-scope folding.

#![allow(dead_code)]

use datafusion::common::tree_node::{TreeNode, Transformed};
use datafusion::logical_expr::{Expr, lit};
use datafusion::scalar::ScalarValue;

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

impl FoldLiterals {
    /// Collect all arg_N indices referenced by the eval expression.
    fn collect_arg_indices(eval: &LeafEval) -> std::collections::HashSet<usize> {
        let mut indices = std::collections::HashSet::new();
        if let LeafEval::DatafusionExpr { logical_expr, .. } = eval {
            let _ = logical_expr.apply(|expr| {
                if let Expr::Column(col) = expr {
                    if let Some(idx) = Self::parse_arg_index(&col.name) {
                        let _ = indices.insert(idx);
                    }
                }
                Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
            });
        }
        indices
    }

    /// Remap arg_N column references in the eval expression according to the mapping.
    ///
    /// `mapping[old_idx]` is the new index for child at old position `old_idx`,
    /// or `None` if that child was folded away.
    fn remap_eval_args(eval: &mut LeafEval, mapping: &[Option<usize>]) {
        if let LeafEval::DatafusionExpr { logical_expr, .. } = eval {
            let old_expr =
                std::mem::replace(logical_expr, Expr::Literal(ScalarValue::Boolean(None), None));
            let result = old_expr.transform(|expr| {
                if let Expr::Column(col) = &expr {
                    if let Some(old_idx) = Self::parse_arg_index(&col.name) {
                        if let Some(new_idx) = mapping.get(old_idx).and_then(|m| *m) {
                            let new_name = format!("arg_{new_idx}");
                            if new_name != col.name {
                                let new_col = Expr::Column(
                                    datafusion::common::Column::from_name(&new_name),
                                );
                                return Ok(Transformed::yes(new_col));
                            }
                        }
                    }
                }
                Ok(Transformed::no(expr))
            });
            if let Ok(Transformed { data, .. }) = result {
                *logical_expr = data;
            }
        }
    }

    /// Parse the index from an `arg_N` column name, or None if not a match.
    fn parse_arg_index(name: &str) -> Option<usize> {
        name.strip_prefix("arg_")
            .and_then(|s| s.parse::<usize>().ok())
    }
}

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

        // Collect arg_N indices referenced by the eval expression.
        let referenced_args = Self::collect_arg_indices(eval);

        // Identify literal children that are NOT referenced by the eval.
        // Only fold literal children that are not referenced by the eval expression.
        let mut any_folded = false;

        // Build full old_idx -> new_idx mapping (None for folded children).
        let mut new_idx = 0usize;
        let mut mapping = Vec::with_capacity(children.len());
        for child in children.iter() {
            if is_literal_expr(child) && !referenced_args.contains(&new_idx) {
                // Fold this literal child: it's not referenced by eval.
                mapping.push(None);
                any_folded = true;
            } else {
                mapping.push(Some(new_idx));
                new_idx += 1;
            }
        }

        // If nothing was folded, no need to modify.
        if !any_folded {
            return;
        }

        // Drain children, keeping only non-folded ones.
        let mut drain_idx = 0usize;
        let non_literal_children: Vec<_> = children
            .drain(..)
            .filter(|child| {
                let is_folded_literal =
                    is_literal_expr(child) && !referenced_args.contains(&drain_idx);
                drain_idx += 1;
                !is_folded_literal
            })
            .collect();

        if non_literal_children.is_empty() {
            // All children were literals -- convert to plain Eval.
            *node = ScopedExpr::Eval {
                scope: DataScope::StaticScalar,
                eval: std::mem::replace(eval, build_empty_eval()),
            };
        } else {
            // Remap arg_N column indices in the eval expression.
            Self::remap_eval_args(eval, &mapping);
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

    /// Scenario: FoldLiterals skips literal children that are referenced by the eval
    /// expression. This prevents breaking comparison/filter expressions where the
    /// literal provides an input value (e.g. CompareFunc(arg_0, arg_1) where arg_1=5).
    /// Guarantees: when a literal child is referenced by the eval via arg_N, it is
    /// preserved in the children list unchanged.
    #[test]
    fn test_fold_literals_skips_referenced_literal_children() {
        // Literal child at index 1 is referenced by eval via arg_1.
        let literal_child = root_eval(lit(5i64));
        let column_child = root_eval(col("value"));

        let mut tree = ScopedExpr::JoinAndEval {
            children: vec![column_child, literal_child],
            join_kind: JoinKind::Outer,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
            eval: LeafEval::new_df_expr(
                Expr::Column(datafusion::common::Column::from_name("arg_0"))
                    .eq(Expr::Column(datafusion::common::Column::from_name("arg_1"))),
                false,
            )
            .unwrap(),
        };

        visit_scoped_expr(&mut FoldLiterals, &mut tree);

        // Both children should be preserved because arg_1 is referenced by eval.
        match &tree {
            ScopedExpr::JoinAndEval { children, .. } => {
                assert_eq!(
                    children.len(),
                    2,
                    "literal child referenced by eval should not be folded"
                );
            }
            other => panic!("expected JoinAndEval, got {other:?}"),
        }
    }

    /// Scenario: FoldLiterals folds literal children that are NOT referenced by the eval.
    /// Guarantees: when a literal child is not referenced by the eval expression via
    /// arg_N, it is removed from the children list.
    #[test]
    fn test_fold_literals_folds_unreferenced_literal_children() {
        // Literal child at index 1 is NOT referenced by eval (eval only uses col("a")).
        let literal_child = root_eval(lit(5i64));
        let column_child = root_eval(col("a"));

        let mut tree = ScopedExpr::JoinAndEval {
            children: vec![column_child, literal_child],
            join_kind: JoinKind::Outer,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
            // Eval only references col("a"), not arg_1.
            eval: LeafEval::new_df_expr(
                Expr::Column(datafusion::common::Column::from_name("a")),
                false,
            )
            .unwrap(),
        };

        visit_scoped_expr(&mut FoldLiterals, &mut tree);

        // Only the non-literal child should remain.
        match &tree {
            ScopedExpr::JoinAndEval { children, .. } => {
                assert_eq!(children.len(), 1, "unreferenced literal should be folded");
            }
            other => panic!("expected JoinAndEval, got {other:?}"),
        }
    }
}
