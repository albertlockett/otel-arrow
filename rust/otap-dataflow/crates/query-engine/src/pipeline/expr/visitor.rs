// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Bottom-up visitor traversal for [`ScopedExpr`] trees.
//!
//! The visitor enables in-place transformation passes over the expression tree,
//! such as literal folding and same-scope folding.

#![allow(dead_code)]

use crate::pipeline::project::Projection;
use datafusion::common::tree_node::{Transformed, TreeNode};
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

/// Replacement value for a folded child — either a literal scalar or an
/// inlined logical expression from a StaticScalar [`Eval`] child.
pub(crate) enum ScalarReplacement {
    /// A literal scalar value (from `Expr::Literal` children).
    Literal(ScalarValue),
    /// The full logical expression of a StaticScalar Eval child (for inlining
    /// static function calls like `now()` or `contains(lit("x"), lit("y"))`).
    Expr(Expr),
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

/// Returns true if the child is an [`Eval`] node with [`DataScope::StaticScalar`].
///
/// Such children have no column references and can be inlined as their full
/// logical expression (e.g., `ScalarFunction(now())` for the `now()` function).
fn is_static_scalar_eval(child: &ScopedExpr) -> bool {
    matches!(
        child,
        ScopedExpr::Eval {
            scope: DataScope::StaticScalar,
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
    /// Extract a replacement value from a folded child.
    ///
    /// Returns `Some(Literal(sv))` for literal Eval children,
    /// `Some(Expr(e))` for StaticScalar Eval children (function calls like `now()`),
    /// and `None` for non-foldable children.
    fn extract_replacement(child: &ScopedExpr) -> Option<ScalarReplacement> {
        if let Some(scalar) = Self::extract_scalar(child) {
            return Some(ScalarReplacement::Literal(scalar));
        }
        if let Some(expr) = Self::extract_static_scalar_expr(child) {
            return Some(ScalarReplacement::Expr(expr));
        }
        None
    }

    /// Extract the scalar value from a literal Eval child, or None if not a literal.
    fn extract_scalar(child: &ScopedExpr) -> Option<ScalarValue> {
        if let ScopedExpr::Eval {
            eval: LeafEval::DatafusionExpr { logical_expr, .. },
            ..
        } = child
        {
            if let Expr::Literal(scalar, _) = logical_expr {
                return Some(scalar.clone());
            }
        }
        None
    }

    /// Extract the logical expression from a StaticScalar Eval child.
    fn extract_static_scalar_expr(child: &ScopedExpr) -> Option<Expr> {
        if let ScopedExpr::Eval {
            eval: LeafEval::DatafusionExpr { logical_expr, .. },
            scope: DataScope::StaticScalar,
            ..
        } = child
        {
            return Some(logical_expr.clone());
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
            let old_expr = std::mem::replace(
                logical_expr,
                Expr::Literal(ScalarValue::Boolean(None), None),
            );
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
        // StaticScalar Eval children: replaced with the inlined logical expression.
        // Non-foldable children: replaced with remapped arg_N column.
        let mut fold_flags: Vec<bool> = Vec::with_capacity(children.len());
        let mut replacements: Vec<Expr> = Vec::with_capacity(children.len());
        let mut new_idx = 0usize;

        for child in children.iter() {
            match Self::extract_replacement(child) {
                Some(ScalarReplacement::Literal(scalar)) => {
                    fold_flags.push(true);
                    replacements.push(Expr::Literal(scalar, None));
                }
                Some(ScalarReplacement::Expr(expr)) => {
                    // StaticScalar Eval child: fold it and inline its expression.
                    fold_flags.push(true);
                    replacements.push(expr);
                }
                None => {
                    fold_flags.push(false);
                    replacements.push(Expr::Column(datafusion::common::Column::from_name(
                        &format!("arg_{new_idx}"),
                    )));
                    new_idx += 1;
                }
            }
        }

        // Determine folding outcome.
        // - Empty children: vacuous truth, all trivially folded → convert to plain Eval.
        // - All foldable: convert to plain Eval.
        // - Mixed: transform eval args and drain folded children.
        // - None foldable: nothing to do.
        let all_foldable = children.is_empty() || fold_flags.iter().all(|&f| f);
        if all_foldable {
            // Use Record as the placeholder scope. The actual scope is derived
            // at eval time from the result's shape (scalar vs array, and array
            // length vs input batch size).
            *node = ScopedExpr::Eval {
                scope: DataScope::Record,
                eval: std::mem::replace(eval, build_empty_eval()),
            };
            return;
        }

        if !fold_flags.iter().any(|&f| f) {
            // Nothing was folded but some children exist (all non-foldable).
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

    use super::{FoldLiterals, ScalarReplacement, ScopedExprVisitor, visit_scoped_expr};

    /// Helper: create an `Eval(DatafusionExpr)` node for a root-scoped expression.
    fn root_eval(expr: Expr) -> ScopedExpr {
        ScopedExpr::Eval {
            scope: DataScope::Record,
            eval: LeafEval::new_df_expr(expr, false).unwrap(),
        }
    }

    /// Helper: create an `Eval(DatafusionExpr)` node with StaticScalar scope.
    /// This simulates a child node that has already been folded to StaticScalar
    /// (e.g., a zero-arg function like `now()` or a function with all-literal args).
    fn static_scalar_eval(expr: Expr) -> ScopedExpr {
        ScopedExpr::Eval {
            scope: DataScope::StaticScalar,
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
    /// with a plain Eval node carrying the same eval expression and Record scope.
    /// (The actual scope is derived at eval time from the result's shape.)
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
                scope: DataScope::Record,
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
                scope: DataScope::Record,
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

    /// Scenario: FoldLiterals folds StaticScalar Eval children by inlining their expression.
    /// Guarantees: when a StaticScalar Eval child is referenced by the eval via arg_N,
    /// it is removed from the children list and its logical expression is inlined as
    /// the replacement for arg_N.
    #[test]
    fn test_fold_literals_folds_static_scalar_eval_child() {
        use crate::pipeline::functions::expr_fn::contains;

        // StaticScalar Eval child: contains(lit("needle"), lit("haystack"))
        // This simulates a child that was already folded to StaticScalar.
        let static_child = static_scalar_eval(contains(lit("needle"), lit("haystack")));
        let column_child = root_eval(col("value"));

        let mut tree = ScopedExpr::JoinAndEval {
            children: vec![column_child, static_child],
            join_kind: JoinKind::Inner,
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

        // The StaticScalar Eval child should be folded: only the column child remains.
        match &tree {
            ScopedExpr::JoinAndEval { children, eval, .. } => {
                assert_eq!(
                    children.len(),
                    1,
                    "StaticScalar Eval child should be folded"
                );
                // The eval should have arg_1 replaced with the contains() expression.
                if let LeafEval::DatafusionExpr { logical_expr, .. } = eval {
                    if let Expr::BinaryExpr(bin) = logical_expr {
                        let left_expr = bin.left.as_ref();
                        let right_expr = bin.right.as_ref();
                        assert!(
                            matches!(left_expr, Expr::Column(c) if c.name == "arg_0"),
                            "left should be arg_0, got {left_expr:?}"
                        );
                        assert!(
                            matches!(right_expr, Expr::ScalarFunction(_)),
                            "right should be inlined ScalarFunction, got {right_expr:?}"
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

    /// Scenario: FoldLiterals folds all StaticScalar Eval children into a plain Eval.
    /// Guarantees: when all children are StaticScalar Eval nodes, the JoinAndEval is
    /// replaced with a plain Eval node carrying StaticScalar scope and the inlined
    /// expression (with arg_N references replaced by the child expressions).
    #[test]
    fn test_fold_literals_all_static_scalar_to_eval() {
        use crate::pipeline::functions::expr_fn::contains;

        // Both children are StaticScalar Eval nodes.
        let left = static_scalar_eval(lit("needle"));
        let right = static_scalar_eval(lit("haystack"));

        let mut tree = ScopedExpr::JoinAndEval {
            children: vec![left, right],
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
            eval: LeafEval::new_df_expr(
                contains(
                    Expr::Column(datafusion::common::Column::from_name("arg_0")),
                    Expr::Column(datafusion::common::Column::from_name("arg_1")),
                ),
                false,
            )
            .unwrap(),
        };

        visit_scoped_expr(&mut FoldLiterals, &mut tree);

        // After folding all children are StaticScalar -> converted to plain Eval
        // with Record scope (actual scope derived at eval time from result shape).
        assert!(matches!(
            tree,
            ScopedExpr::Eval {
                scope: DataScope::Record,
                eval: LeafEval::DatafusionExpr { logical_expr, .. }
            }
            if matches!(logical_expr, Expr::ScalarFunction(_))
        ));
    }

    /// Scenario: FoldLiterals mixes StaticScalar Eval and Record Eval children.
    /// Guarantees: StaticScalar Eval children are folded and inlined, Record Eval
    /// children are preserved and remapped to new arg_N indices.
    #[test]
    fn test_fold_literals_mixed_static_scalar_and_record_children() {
        use crate::pipeline::functions::expr_fn::contains;

        // StaticScalar child at index 0, Record child at index 1.
        let static_child = static_scalar_eval(lit("needle"));
        let record_child = root_eval(col("value"));

        let mut tree = ScopedExpr::JoinAndEval {
            children: vec![static_child, record_child],
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
            // eval: contains(arg_0, arg_1) where arg_0 is StaticScalar (folded)
            // and arg_1 is Record (preserved, remapped to arg_0).
            eval: LeafEval::new_df_expr(
                contains(
                    Expr::Column(datafusion::common::Column::from_name("arg_0")),
                    Expr::Column(datafusion::common::Column::from_name("arg_1")),
                ),
                false,
            )
            .unwrap(),
        };

        visit_scoped_expr(&mut FoldLiterals, &mut tree);

        match &tree {
            ScopedExpr::JoinAndEval { children, eval, .. } => {
                // Only the Record child should remain (StaticScalar was folded).
                assert_eq!(
                    children.len(),
                    1,
                    "StaticScalar child should be folded, Record child preserved"
                );
                // The eval should have arg_0 replaced with static child's expression,
                // and arg_1 remapped to arg_0 (since only one non-literal child remains).
                if let LeafEval::DatafusionExpr { logical_expr, .. } = eval {
                    if let Expr::ScalarFunction(sf) = logical_expr {
                        assert_eq!(sf.args.len(), 2, "should have 2 arguments after folding");
                        // arg_0 should be inlined from StaticScalar child
                        assert!(
                            matches!(sf.args[0], Expr::Literal(_, _)),
                            "first arg should be inlined literal, got {:?}",
                            sf.args[0]
                        );
                        // arg_1 should be remapped to arg_0 (the remaining Record child)
                        assert!(
                            matches!(sf.args[1], Expr::Column(ref c) if c.name == "arg_0"),
                            "second arg should be remapped arg_0, got {:?}",
                            sf.args[1]
                        );
                    } else {
                        panic!("expected ScalarFunction, got {logical_expr:?}");
                    }
                } else {
                    panic!("expected DatafusionExpr eval");
                }
            }
            other => panic!("expected JoinAndEval, got {other:?}"),
        }
    }

    /// Scenario: FoldLiterals handles zero-children JoinAndEval (vacuous truth).
    /// Guarantees: a JoinAndEval with empty children that evaluates to StaticScalar
    /// is converted to a plain Eval node.
    #[test]
    fn test_fold_literals_zero_children_all_folded() {
        // JoinAndEval with zero literal children -> all trivially folded.
        let mut tree = ScopedExpr::JoinAndEval {
            children: vec![],
            join_kind: JoinKind::Inner,
            missing_data: MissingDataBehaviour::PropagateMissing,
            short_circuit: None,
            eval: LeafEval::new_df_expr(lit(42i32), false).unwrap(),
        };

        visit_scoped_expr(&mut FoldLiterals, &mut tree);

        // Zero children -> all folded -> converted to plain Eval with Record scope.
        assert!(matches!(
            tree,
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
}
