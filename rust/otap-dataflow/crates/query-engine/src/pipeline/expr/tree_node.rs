// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! [`TreeNode`] for [`ScopedExpr`].
//!
//! Implementing DataFusion's [`TreeNode`] gives `ScopedExpr` the full suite of traversal and
//! rewrite APIs -- `apply`, `visit`, `transform`, `rewrite` and friends -- from the two
//! structural methods below. This is the same machinery DataFusion uses to walk and optimize
//! `Expr` and `LogicalPlan`, so the vocabulary is already familiar in this crate.
//!
//! The intended uses are tree analysis and rewrites: wrapping nodes for inspection (the
//! expression visualizer) and, later, optimizer-style passes such as constant folding or
//! scope coalescing.
//!
//! `Custom` nodes are a traversal leaf for rewrites. A `Custom` node owns its children behind
//! a [`ScopedExprExt`](super::ScopedExprExt) trait object, so a rewriter cannot reattach new
//! children through it. Read-only walks still descend into those children.

use datafusion::common::Result;
use datafusion::common::tree_node::{
    Transformed, TreeNode, TreeNodeContainer, TreeNodeIterator, TreeNodeRecursion,
    TreeNodeRefContainer,
};

use super::ScopedExpr;

/// Lets `ScopedExpr` act as a one-element container of itself, which the tuple and iterator
/// helpers below build on when a node has several children.
impl<'a> TreeNodeContainer<'a, Self> for ScopedExpr {
    fn apply_elements<F: FnMut(&'a Self) -> Result<TreeNodeRecursion>>(
        &'a self,
        mut f: F,
    ) -> Result<TreeNodeRecursion> {
        f(self)
    }

    fn map_elements<F: FnMut(Self) -> Result<Transformed<Self>>>(
        self,
        mut f: F,
    ) -> Result<Transformed<Self>> {
        f(self)
    }
}

impl TreeNode for ScopedExpr {
    fn apply_children<'n, F: FnMut(&'n Self) -> Result<TreeNodeRecursion>>(
        &'n self,
        f: F,
    ) -> Result<TreeNodeRecursion> {
        match self {
            ScopedExpr::Eval { .. } => Ok(TreeNodeRecursion::Continue),
            ScopedExpr::JoinAndEval { children, .. } => children.apply_elements(f),
            ScopedExpr::BitmapAnd(left, right) | ScopedExpr::BitmapOr(left, right) => {
                (left.as_ref(), right.as_ref()).apply_ref_elements(f)
            }
            ScopedExpr::BitmapNot(child) => child.as_ref().apply_elements(f),
            ScopedExpr::Custom(ext) => ext.children().iter().apply_until_stop(f),
        }
    }

    fn map_children<F: FnMut(Self) -> Result<Transformed<Self>>>(
        self,
        mut f: F,
    ) -> Result<Transformed<Self>> {
        match self {
            ScopedExpr::Eval { .. } | ScopedExpr::Custom(_) => Ok(Transformed::no(self)),
            ScopedExpr::JoinAndEval {
                children,
                eval,
                default_null_children,
                align_children_to_record,
                short_circuit,
            } => children.map_elements(f)?.map_data(|children| {
                Ok(ScopedExpr::JoinAndEval {
                    children,
                    eval,
                    default_null_children,
                    align_children_to_record,
                    short_circuit,
                })
            }),
            ScopedExpr::BitmapAnd(left, right) => map_boxed_pair(left, right, f)?
                .map_data(|(left, right)| Ok(ScopedExpr::BitmapAnd(left, right))),
            ScopedExpr::BitmapOr(left, right) => map_boxed_pair(left, right, f)?
                .map_data(|(left, right)| Ok(ScopedExpr::BitmapOr(left, right))),
            ScopedExpr::BitmapNot(child) => {
                f(*child)?.map_data(|child| Ok(ScopedExpr::BitmapNot(Box::new(child))))
            }
        }
    }
}

/// Apply `f` to two boxed children in order, threading `Transformed` state so a `Stop` in the
/// first child skips the second. Unboxed by hand because `Box<ScopedExpr>` cannot use the
/// generic container path: that path needs `ScopedExpr: Default`, which the enum has no
/// meaningful value for.
fn map_boxed_pair<F: FnMut(ScopedExpr) -> Result<Transformed<ScopedExpr>>>(
    left: Box<ScopedExpr>,
    right: Box<ScopedExpr>,
    mut f: F,
) -> Result<Transformed<(Box<ScopedExpr>, Box<ScopedExpr>)>> {
    f(*left)?
        .map_data(|left| Ok((Box::new(left), right)))?
        .transform_sibling(|(left, right)| f(*right)?.map_data(|right| Ok((left, Box::new(right)))))
}

#[cfg(test)]
mod tests {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::{col, lit};

    use super::ScopedExpr;
    use crate::pipeline::expr::{DataScope, LeafEval, RecordScope};

    /// A root-scoped `Eval` leaf wrapping `<column> == <value>`, used to give each node in a
    /// test tree a distinguishable logical expression.
    fn leaf(column: &str, value: &str) -> ScopedExpr {
        ScopedExpr::Eval {
            scope: DataScope::Record(RecordScope::Signal),
            eval: LeafEval::new_df_expr(col(column).eq(lit(value)), false).unwrap(),
        }
    }

    /// Returns true when the node is an `Eval` whose logical expression mentions the column.
    fn eval_mentions(node: &ScopedExpr, column: &str) -> bool {
        match node {
            ScopedExpr::Eval {
                eval: LeafEval::DatafusionExpr { logical_expr, .. },
                ..
            } => logical_expr.to_string().contains(column),
            _ => false,
        }
    }

    /// A tree with every structural variant:
    ///
    /// ```text
    /// BitmapAnd
    ///   left:  BitmapNot -> JoinAndEval[ leaf(a), leaf(b) ]
    ///   right: BitmapOr  -> leaf(c), leaf(d)
    /// ```
    fn sample_tree() -> ScopedExpr {
        let join = ScopedExpr::JoinAndEval {
            children: vec![leaf("col_a", "1"), leaf("col_b", "2")],
            eval: LeafEval::new_df_expr(col("arg_0").eq(col("arg_1")), false).unwrap(),
            default_null_children: false,
            align_children_to_record: false,
            short_circuit: None,
        };
        let left = ScopedExpr::BitmapNot(Box::new(join));
        let right =
            ScopedExpr::BitmapOr(Box::new(leaf("col_c", "3")), Box::new(leaf("col_d", "4")));
        ScopedExpr::BitmapAnd(Box::new(left), Box::new(right))
    }

    /// Scenario: `apply` walks a tree spanning every `ScopedExpr` variant.
    /// Guarantees: the visitor sees every node exactly once, so no variant is skipped during a
    /// read-only traversal.
    #[test]
    fn apply_visits_every_node_once() {
        let tree = sample_tree();
        let mut count = 0;
        let _ = tree
            .apply(|_| {
                count += 1;
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();

        // BitmapAnd + BitmapNot + JoinAndEval + 4 leaves + BitmapOr = 8 nodes.
        assert_eq!(count, 8);
    }

    /// Scenario: `apply` returns `Stop` from the visitor at the root.
    /// Guarantees: `Stop` halts the walk immediately, before any child is visited.
    #[test]
    fn apply_stops_on_request() {
        let tree = sample_tree();
        let mut count = 0;
        let _ = tree
            .apply(|_| {
                count += 1;
                Ok(TreeNodeRecursion::Stop)
            })
            .unwrap();

        assert_eq!(count, 1);
    }

    /// Scenario: `transform` rewrites one leaf deep inside a tree spanning every variant.
    /// Guarantees: the rewrite reaches a `JoinAndEval` child through `BitmapAnd`/`BitmapNot`,
    /// replaces only the targeted leaf, and leaves the surrounding structure intact.
    #[test]
    fn transform_rewrites_nested_leaf() {
        let rewritten = sample_tree()
            .transform(|node| {
                if eval_mentions(&node, "col_a") {
                    Ok(datafusion::common::tree_node::Transformed::yes(leaf(
                        "col_replaced",
                        "1",
                    )))
                } else {
                    Ok(datafusion::common::tree_node::Transformed::no(node))
                }
            })
            .unwrap();

        assert!(rewritten.transformed);

        let mut saw_replacement = false;
        let mut saw_original = false;
        let _ = rewritten
            .data
            .apply(|node| {
                saw_replacement |= eval_mentions(node, "col_replaced");
                saw_original |= eval_mentions(node, "col_a");
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();

        assert!(saw_replacement);
        assert!(!saw_original);
    }
}
