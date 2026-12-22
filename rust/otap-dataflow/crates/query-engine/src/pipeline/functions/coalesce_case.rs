// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Prototype wrapper that intercepts `CaseExpr` nodes in the physical expression tree.
//!
//! During physical expression planning, `coalesce` expands into a `CASE` expression.
//! DataFusion then inserts a `TRY_CAST` to reconcile mixed types (AnyValue struct vs
//! plain scalars) across CASE branches, which it cannot support.
//!
//! This module provides a tree-transform that finds `CaseExpr` nodes and replaces them
//! with a custom `PhysicalExpr` wrapper.  The wrapper currently delegates to the original
//! expression (no coercion logic yet) -- this phase simply validates that the
//! transform-wraps-execute pipeline works end-to-end.
//!
//! The wrapper will be extended in a follow-up to perform AnyValue type coercion
//! at evaluation time.

use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::expressions::CaseExpr;
use datafusion::physical_expr_common::physical_expr::{
    PhysicalExpr, with_new_children_if_necessary,
};
use datafusion::logical_expr::ColumnarValue;

/// A physical expression wrapper that intercepts `CaseExpr` nodes.
///
/// Currently just delegates to the inner expression.  In the final
/// implementation this will perform AnyValue coercion for coalesce-derived
/// CASE expressions.
#[derive(Debug, Clone)]
pub struct CoalesceCaseHandler {
    /// The wrapped case expression.
    inner: Arc<dyn PhysicalExpr>,
}

impl CoalesceCaseHandler {
    /// Creates a new wrapper around the given physical expression.
    pub fn new(inner: Arc<dyn PhysicalExpr>) -> Self {
        Self { inner }
    }

    /// Extracts the inner expression.
    pub fn inner(&self) -> &Arc<dyn PhysicalExpr> {
        &self.inner
    }
}

impl PartialEq for CoalesceCaseHandler {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

impl Eq for CoalesceCaseHandler {}

impl Hash for CoalesceCaseHandler {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.inner).hash(state);
    }
}

// ---------------------------------------------------------------------------
// Display
// ---------------------------------------------------------------------------

impl Display for CoalesceCaseHandler {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "coalesce_case({})", self.inner)
    }
}

// ---------------------------------------------------------------------------
// PhysicalExpr
// ---------------------------------------------------------------------------

impl PhysicalExpr for CoalesceCaseHandler {
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.inner.children()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        with_new_children_if_necessary(self, children)
    }

    fn data_type(&self, input_schema: &arrow::datatypes::Schema) -> Result<DataType> {
        self.inner.data_type(input_schema)
    }

    fn nullable(&self, input_schema: &arrow::datatypes::Schema) -> Result<bool> {
        self.inner.nullable(input_schema)
    }

    fn return_field(&self, input_schema: &arrow::datatypes::Schema) -> Result<Arc<Field>> {
        self.inner.return_field(input_schema)
    }

    fn evaluate(&self, batch: &arrow::array::RecordBatch) -> Result<ColumnarValue> {
        self.inner.evaluate(batch)
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.inner.fmt_sql(f)
    }
}

/// Transforms the physical expression tree, replacing any `CaseExpr` node
/// with a [`CoalesceCaseHandler`] wrapper.
///
/// This is the first phase of the coalesce fix: it validates that
/// tree traversal and node replacement work.  The handler currently
/// just delegates to the original expression.
pub fn rewrite_case_expr(
    expr: Arc<dyn PhysicalExpr>,
) -> Result<Arc<dyn PhysicalExpr>> {
    let transformed = expr.transform_up(|node| {
        // Check if this node is a CaseExpr using PhysicalExpr's built-in type check
        if node.is::<CaseExpr>() {
            // The node is already an Arc<CaseExpr> internally (Arc<dyn PhysicalExpr>).
            // We need to clone the Arc reference and wrap it in our handler.
            // Since we can't downcast to CaseExpr (no Clone impl), just clone the whole Arc
            // and wrap it. The inner type check already confirms it's a CaseExpr.
            let wrapped: Arc<dyn PhysicalExpr> =
                Arc::new(CoalesceCaseHandler::new(Arc::clone(&node)));
            return Ok(Transformed::yes(wrapped));
        }
        Ok(Transformed::no(node))
    })?;
    Ok(transformed.data)
}

#[cfg(test)]
mod test {
    use super::*;

    use arrow::array::{Int32Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::tree_node::Transformed;
    use datafusion::logical_expr::{col, lit};
    use datafusion::physical_expr::create_physical_expr;
    use datafusion::prelude::SessionContext;

    /// Schema: [a: Int32, b: Int32, c: Utf8]
    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("c", DataType::Utf8, true),
        ]))
    }

    /// Test: basic tree transform finds and wraps a CaseExpr
    /// Guarantees: transform_up rewrites the tree, replacing CaseExpr
    /// with a CoalesceCaseHandler wrapper.
    #[test]
    fn test_transform_finds_case_expr() {
        let schema = test_schema();
        let df_schema =
            datafusion::common::DFSchema::try_from(schema.as_ref().clone()).unwrap();
        let ctx = SessionContext::new();

        // Build a CASE expression: CASE WHEN a > 0 THEN b ELSE c END
        let logical_expr = datafusion::logical_expr::Expr::Case(
            datafusion::logical_expr::Case::new(
                None,
                vec![(
                    Box::new(col("a").gt(lit(0))),
                    Box::new(col("b")),
                )],
                Some(Box::new(col("c"))),
            ),
        );

        // Create physical expression
        let physical_expr: Arc<dyn PhysicalExpr> = create_physical_expr(
            &logical_expr,
            &df_schema,
            ctx.state().execution_props(),
            &Default::default(),
        )
        .unwrap();

        // Verify the original tree contains a CaseExpr
        let has_case = physical_expr.exists(|node| Ok(node.is::<CaseExpr>()))
            .unwrap();
        assert!(
            has_case,
            "expected tree to contain a CaseExpr"
        );

        // Apply the rewrite
        let rewritten = rewrite_case_expr(physical_expr).unwrap();

        // Verify the rewritten tree root is now CoalesceCaseHandler
        let has_handler = rewritten.is::<CoalesceCaseHandler>();
        assert!(
            has_handler,
            "expected root to be CoalesceCaseHandler after rewrite"
        );
    }

    /// Test: evaluate through the wrapper produces same result as original
    /// Guarantees: CoalesceCaseHandler delegates correctly, returning
    /// the expected CASE value for each row.
    #[tokio::test]
    async fn test_wrapper_evaluate_delegates() {
        let schema = test_schema();
        let df_schema =
            datafusion::common::DFSchema::try_from(schema.as_ref().clone()).unwrap();
        let ctx = SessionContext::new();

        // Build: CASE WHEN a > 0 THEN b ELSE -1 END
        let logical_expr = datafusion::logical_expr::Expr::Case(
            datafusion::logical_expr::Case::new(
                None,
                vec![(
                    Box::new(col("a").gt(lit(0))),
                    Box::new(col("b")),
                )],
                Some(Box::new(lit(-1i32))),
            ),
        );

        let physical_expr: Arc<dyn PhysicalExpr> = create_physical_expr(
            &logical_expr,
            &df_schema,
            ctx.state().execution_props(),
            &Default::default(),
        )
        .unwrap();

        let rewritten = rewrite_case_expr(physical_expr).unwrap();

        // Create test batch
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, -1, 0])),   // a
                Arc::new(Int32Array::from(vec![10, 20, 30])), // b
                Arc::new(StringArray::from(vec!["x", "y", "z"])), // c
            ],
        )
        .unwrap();

        // Evaluate through wrapper
        let result = rewritten.evaluate(&batch).unwrap();

        // The CASE: a>0 -> b, else -1
        // Row 0: a=1>0 -> b=10
        // Row 1: a=-1 not>0 -> -1
        // Row 2: a=0 not>0 -> -1
        match result {
            ColumnarValue::Array(arr) => {
                let int_arr = arr.as_any().downcast_ref::<Int32Array>().unwrap();
                assert_eq!(int_arr.value(0), 10, "row 0: a=1>0 should return b=10");
                assert_eq!(
                    int_arr.value(1), -1,
                    "row 1: a=-1<=0 should return -1"
                );
                assert_eq!(
                    int_arr.value(2), -1,
                    "row 2: a=0 not>0 should return -1"
                );
            }
            other => panic!("expected array result, got {:?}", other),
        }
    }
}
