// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Bottom-up visitor traversal for [`ScopedExpr`] trees.
//!
//! The visitor enables in-place transformation passes over the expression tree,
//! such as literal folding and same-scope folding.

#![allow(dead_code)]

use crate::pipeline::project::Projection;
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
    /// Extract the scalar value from a literal Eval child, or None if not a literal.
    fn extract_scalar(child: &ScopedExpr) -> Option<ScalarValue> {
        if let ScopedExpr::Eval {
            eval: LeafEval::DatafusionExpr { logical_expr, .. },
            ..
        } = child {
            if let Expr::Literal(scalar, _) = logical_expr {
                return Some(scalar.clone());
            }
        }
        None
    }

    /// Replace arg_N column references in the eval expression.
    ///
    /// `replacements[old_idx]` is what `arg_old_idx` should become:
    /// - a literal value for folded literal children
    /// - a remapped `arg_new_idx` column for remaining non-literal children
    ///
    /// Also rebuilds the projection and clears the cached physical expression
    /// so they stay in sync with the rewritten expression.
    fn transform_eval_args(eval: &mut LeafEval, replacements: &[Expr]) {
        if let LeafEval::DatafusionExpr {
            logical_expr,
            physical_expr,
            projection,
            ..
        } = eval
        {
            let old_expr =
                std::mem::replace(logical_expr, Expr::Literal(ScalarValue::Boolean(None), None));
            let result = old_expr.transform(|expr| {
                if let Expr::Column(col) = &expr {
                    if let Some(old_idx) = Self::parse_arg_index(&col.name) {
                        if let Some(replacement) = replacements.get(old_idx) {
                            return Ok(Transformed::yes(replacement.clone()));
                        }
                    }
                }
                Ok(Transformed::no(expr))
            });
            if let Ok(Transformed { data, .. }) = result {
                *logical_expr = data;
            }

            // Clear stale cached physical expression.
            *physical_expr = None;

            // Rebuild projection from the rewritten expression.
            *projection = Projection::try_new(logical_expr)
                .expect("failed to rebuild projection after literal folding");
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

        // Build replacement expressions for each arg_N.
        // Literal children: replaced with lit(scalar_value).
        // Non-literal children: replaced with remapped arg_N column.
        let mut fold_flags: Vec<bool> = Vec::with_capacity(children.len());
        let mut replacements: Vec<Expr> = Vec::with_capacity(children.len());
        let mut new_idx = 0usize;

        for child in children.iter() {
            if let Some(scalar) = Self::extract_scalar(child) {
                fold_flags.push(true);
                replacements.push(Expr::Literal(scalar.clone(), None));
            } else {
                fold_flags.push(false);
                replacements.push(Expr::Column(
                    datafusion::common::Column::from_name(&format!("arg_{new_idx}")),
                ));
                new_idx += 1;
            }
        }

        // If nothing was folded, no need to modify.
        if !fold_flags.iter().any(|&f| f) {
            return;
        }

        // If ALL children are folded, convert to a plain Eval.
        if fold_flags.iter().all(|&f| f) {
            *node = ScopedExpr::Eval {
                scope: DataScope::StaticScalar,
                eval: std::mem::replace(eval, build_empty_eval()),
            };
            return;
        }

        // Replace arg_N references in the eval with the computed replacements.
        Self::transform_eval_args(eval, &replacements);

        // Drain folded children.
        *children = children
            .drain(..)
            .zip(fold_flags.into_iter())
            .filter_map(|(child, folded)| if !folded { Some(child) } else { None })
            .collect();
    }
}

/// Returns true if the expression is a scalar function call whose arguments are
/// all literals (or themselves static function calls), i.e. the call does not
/// depend on any input data.
fn is_static_function_call(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarFunction(sf) => {
            println!("------------------ sf = {sf:#?}");
            // An empty argument list satisfies "all args are literals" vacuously,
            // so this also covers the no-arg case.
            let g = sf.args.iter().all(|arg| match arg {
                Expr::Literal(_, _) => true,
                Expr::ScalarFunction(_) => is_static_function_call(arg),
                _ => false,
            });

            println!("g = {g:?}");
            g
        }
        _ => false,
    }
}

/// A pass that folds static (data-independent) scalar function calls out of
/// [`JoinAndEval`] nodes.
///
/// When a `JoinAndEval`'s eval expression is a scalar function call whose
/// arguments are all literals (or the call takes no arguments), the call does
/// not depend on any input data, so the join is unnecessary: the children's
/// results are unused. The node is converted to a plain `Eval` and the
/// children are dropped.
pub(crate) struct FoldStaticFunctions;

impl ScopedExprVisitor for FoldStaticFunctions {
    fn visit(&mut self, node: &mut ScopedExpr) {
        let ScopedExpr::JoinAndEval { eval, .. } = node else {
            return;
        };

        let is_static = match eval {
            LeafEval::DatafusionExpr { logical_expr, .. } => {
                is_static_function_call(logical_expr)
            }
            _ => false,
        };

        if !is_static {
            return;
        }

        // The eval does not reference any of the children's output, so the join
        // is unnecessary. Take the eval out and rebuild the node as a plain
        // Eval, dropping the children.
        let eval = std::mem::replace(eval, build_empty_eval());
        *node = ScopedExpr::Eval {
            scope: DataScope::Record,
            eval,
        };
    }
}

#[cfg(test)]
mod test {
    use std::ops::Add;

    use datafusion::logical_expr::{Expr, col, lit};
    use datafusion::scalar::ScalarValue;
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

    /// Scenario: FoldLiterals folds literal children that ARE referenced by the eval
    /// expression by inlining their scalar value. For example, CompareFunc(arg_0, arg_1)
    /// where arg_1=5 becomes col("arg_0").eq(lit(5)) with the literal child removed.
    /// Guarantees: when a literal child is referenced by the eval via arg_N, it is
    /// folded and the arg_N reference is replaced with the literal value in the eval.
    #[test]
    fn test_fold_literals_folds_referenced_literal_children() {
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

        // The literal child should be folded: only the column child remains.
        match &tree {
            ScopedExpr::JoinAndEval { children, eval, .. } => {
                assert_eq!(
                    children.len(),
                    1,
                    "literal child should be folded even when referenced"
                );
                // The eval should have arg_1 replaced with lit(5).
                if let LeafEval::DatafusionExpr { logical_expr, .. } = eval {
                    if let Expr::BinaryExpr(bin) = logical_expr {
                        let left_expr = bin.left.as_ref();
                        let right_expr = bin.right.as_ref();
                        assert!(
                            matches!(left_expr, Expr::Column(c) if c.name == "arg_0"),
                            "left should be arg_0, got {left_expr:?}"
                        );
                        assert!(
                            matches!(right_expr, Expr::Literal(sv, _) if matches!(sv, ScalarValue::Int64(Some(5)))),
                            "right should be lit(5), got {right_expr:?}"
                        );
                    } else {
                        panic!("expected BinaryExpr, got {logical_expr:?}");
                    }
                } else {
                    panic!("expected DatafusionExpr eval");
                }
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
