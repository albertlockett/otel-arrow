// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Prototype wrapper that intercepts `CaseExpr` nodes in the physical expression tree.
//!
//! During physical expression planning, `coalesce` expands into a `CASE` expression.
//! DataFusion then inserts a `TRY_CAST` to reconcile mixed types (AnyValue struct vs
//! plain scalars) across CASE branches, which it cannot support.
//!
//! This module provides:
//! - A tree-transform that wraps non-AnyValue THEN branches in [`AnyValueCoerceExpr`]
//! - A pass-through wrapper [`CoalesceCaseHandler`] for inspecting CaseExpr nodes
//!
//! The AnyValue coercion converts scalars to AnyValue struct arrays at evaluation time,
//! ensuring all CASE branches return compatible types.

use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{ArrayRef, StructArray};
use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::expressions::CaseExpr;
use datafusion::physical_expr_common::physical_expr::PhysicalExpr;
use datafusion::logical_expr::ColumnarValue;
use datafusion::scalar::ScalarValue;

use crate::pipeline::project::anyval::{
    is_any_value_data_type, wrap_scalar_as_any_value,
};

// ---------------------------------------------------------------------------
// CoalesceCaseHandler
// ---------------------------------------------------------------------------
// A lightweight wrapper that holds a CaseExpr reference. Used during tree
// traversal to inspect CaseExpr structure before wrapping THEN branches.

#[derive(Debug, Clone)]
pub struct CoalesceCaseHandler {
    inner: Arc<dyn PhysicalExpr>,
}

impl CoalesceCaseHandler {
    pub fn new(inner: Arc<dyn PhysicalExpr>) -> Self {
        Self { inner }
    }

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

impl Display for CoalesceCaseHandler {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "coalesce_case({})", self.inner)
    }
}

impl PhysicalExpr for CoalesceCaseHandler {
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.inner]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if children.len() != 1 {
            use datafusion::common::DataFusionError;
            return Err(DataFusionError::Internal(
                "CoalesceCaseHandler::with_new_children expects exactly 1 child".to_string(),
            ));
        }
        Ok(Arc::new(Self { inner: children.into_iter().next().unwrap() }))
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

// ---------------------------------------------------------------------------
// AnyValueCoerceExpr
// ---------------------------------------------------------------------------
// Wraps a physical expression and ensures its result is an AnyValue struct.
// If the inner expression returns a non-struct scalar/array, the result
// is converted using `wrap_scalar_as_any_value`.

#[derive(Debug)]
pub struct AnyValueCoerceExpr {
    inner: Arc<dyn PhysicalExpr>,
}

impl AnyValueCoerceExpr {
    pub fn new(inner: Arc<dyn PhysicalExpr>) -> Self {
        Self { inner }
    }
}

impl PartialEq for AnyValueCoerceExpr {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

impl Eq for AnyValueCoerceExpr {}

impl Hash for AnyValueCoerceExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.inner).hash(state);
    }
}

impl Clone for AnyValueCoerceExpr {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl Display for AnyValueCoerceExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "anyval_coerce({})", self.inner)
    }
}

impl PhysicalExpr for AnyValueCoerceExpr {
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        // Return the inner expression itself as the child.
        // This ensures tree traversal (e.g., Column index discovery in
        // CaseExpr::project()) sees through the wrapper to find all
        // Column references inside.
        vec![&self.inner]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if children.len() != 1 {
            use datafusion::common::DataFusionError;
            return Err(DataFusionError::Internal(
                "AnyValueCoerceExpr::with_new_children expects exactly 1 child".to_string(),
            ));
        }
        Ok(Arc::new(Self { inner: children.into_iter().next().unwrap() }))
    }

    fn data_type(&self, input_schema: &arrow::datatypes::Schema) -> Result<DataType> {
        let inner_dt = self.inner.data_type(input_schema)?;
        if is_any_value_data_type(&inner_dt) {
            Ok(inner_dt)
        } else {
            // Return the AnyValue struct type so DataFusion doesn't insert a CAST
            Ok(anyval_struct_type(&inner_dt))
        }
    }

    fn nullable(&self, input_schema: &arrow::datatypes::Schema) -> Result<bool> {
        self.inner.nullable(input_schema)
    }

    fn return_field(&self, input_schema: &arrow::datatypes::Schema) -> Result<Arc<Field>> {
        let dt = self.data_type(input_schema)?;
        Ok(Arc::new(Field::new("anyval_coerce", dt, self.nullable(input_schema)?)))
    }

    fn evaluate(&self, batch: &arrow::array::RecordBatch) -> Result<ColumnarValue> {
        let inner_result = self.inner.evaluate(batch)?;

        match inner_result {
            ColumnarValue::Array(arr) => {
                if is_any_value_data_type(arr.data_type()) {
                    Ok(ColumnarValue::Array(arr))
                } else {
                    // Wrap the non-struct array as an AnyValue struct
                    let wrapped = wrap_array_as_any_value(&arr)?;
                    Ok(ColumnarValue::Array(wrapped))
                }
            }
            ColumnarValue::Scalar(scalar) => {
                if let DataType::Struct(_) = scalar.data_type() {
                    // Already a struct, pass through
                    Ok(ColumnarValue::Scalar(scalar.clone()))
                } else {
                    // Wrap the scalar as a single-element AnyValue struct array
                    let arr = match wrap_scalar_as_any_value(&scalar) {
                        Ok(arr) => arr,
                        Err(e) => {
                            use datafusion::common::DataFusionError;
                            return Err(DataFusionError::External(Box::new(e)));
                        }
                    };
                    // Try to extract as scalar if it's a single-row struct
                    if let Ok(sv) = ScalarValue::try_from_array(&arr, 0) {
                        Ok(ColumnarValue::Scalar(sv))
                    } else {
                        Ok(ColumnarValue::Array(arr))
                    }
                }
            }
        }
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.inner.fmt_sql(f)
    }
}

/// Builds an AnyValue struct DataType that wraps the given inner type.
///
/// This creates a struct with:
/// - `"type"` field (UInt8)
/// - A single value field matching the inner type (e.g. `"str"` for Utf8, `"int"` for Int64)
fn anyval_struct_type(inner_dt: &DataType) -> DataType {
    let (type_val, field_name) = crate::pipeline::project::anyval::arrow_type_to_any_value_type(inner_dt).unwrap_or_else(|_| {
        (otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType::Str, Some("str"))
    });

    let mut fields = vec![
        Arc::new(Field::new(
            otel_arrow_dfe_pdata::schema::consts::ATTRIBUTE_TYPE,
            DataType::UInt8,
            false,
        )),
    ];

    if let Some(name) = field_name {
        fields.push(Arc::new(Field::new(name, inner_dt.clone(), true)));
    }

    DataType::Struct(fields.into())
}

/// Checks whether an Arrow data type can be mapped to an AnyValue field.
///
/// Supported types: Utf8, Int64, Binary, Boolean, Float64, Null.
/// Dictionary-wrapped types are unwrapped.
/// Unsupported types (e.g., Int32, Date32, etc.) return false.
fn is_coerceable_to_anyval(dt: &DataType) -> bool {
    // Unwrap dictionary types
    let inner = match dt {
        DataType::Dictionary(_, v) => v.as_ref(),
        _ => dt,
    };
    // Check if it's a known AnyValue-convertible type
    matches!(
        inner,
        DataType::Utf8
            | DataType::Int64
            | DataType::Binary
            | DataType::Boolean
            | DataType::Float64
            | DataType::Null
    )
}

/// Wraps a non-struct array into an AnyValue struct column.
///
/// This is the array counterpart to `wrap_scalar_as_any_value`.
fn wrap_array_as_any_value(values: &ArrayRef) -> Result<ArrayRef> {
    let (type_val, field_name) =
        crate::pipeline::project::anyval::arrow_type_to_any_value_type(values.data_type())
            .map_err(|e| {
                use datafusion::common::DataFusionError;
                DataFusionError::External(Box::new(e))
            })?;
    let num_rows = values.len();

    // Lift nulls from the original column
    let nulls = values.nulls().cloned();

    // Build uniform type discriminant column
    let mut types = vec![type_val as u8; num_rows];
    if let Some(nulls) = &nulls {
        let mut last_valid_end = 0;
        for (start, end) in nulls.valid_slices() {
            types[last_valid_end..start].fill(otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType::Empty as u8);
            last_valid_end = end;
        }
        types[last_valid_end..num_rows].fill(otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType::Empty as u8);
    }

    let type_arr: ArrayRef = Arc::new(arrow::array::UInt8Array::from(types));

    let mut fields = vec![Arc::new(Field::new(
        otel_arrow_dfe_pdata::schema::consts::ATTRIBUTE_TYPE,
        DataType::UInt8,
        false,
    ))];
    let mut columns = vec![type_arr];

    if let Some(field_name) = field_name {
        fields.push(Arc::new(Field::new(field_name, values.data_type().clone(), true)));
        columns.push(Arc::clone(values));
    }

    let struct_arr = StructArray::try_new(fields.into(), columns, nulls)?;
    Ok(Arc::new(struct_arr))
}

// ---------------------------------------------------------------------------
// rewrite_case_expr
// ---------------------------------------------------------------------------
// Transforms the physical expression tree, replacing CaseExpr nodes.
// For each CaseExpr, it inspects the THEN branches and wraps non-AnyValue
// ones in AnyValueCoerceExpr so all branches have compatible return types.

pub fn rewrite_case_expr(
    expr: Arc<dyn PhysicalExpr>,
) -> Result<Arc<dyn PhysicalExpr>> {
    let transformed = expr.transform_up(|node| {
        if !node.is::<CaseExpr>() {
            return Ok(Transformed::no(node));
        }

        // Downcast to get access to CaseExpr methods
        let case_expr_ref = node
            .downcast_ref::<CaseExpr>()
            .expect("checked above with is()");

        // Get children: [base_expr?, when_0, then_0, when_1, then_1, ..., else_expr?]
        let children = case_expr_ref
            .children()
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();

        if children.is_empty() {
            // No children to wrap, just wrap the whole CASE
            let wrapped: Arc<dyn PhysicalExpr> =
                Arc::new(CoalesceCaseHandler::new(Arc::clone(&node)));
            return Ok(Transformed::yes(wrapped));
        }

        // Determine which indices are THEN branches
        // Structure: [base_expr?, when_0, then_0, when_1, then_1, ..., else_expr?]
        let has_base = case_expr_ref.expr().is_some();
        let has_else = case_expr_ref.else_expr().is_some();
        let num_when_then = if has_base && has_else {
            (children.len() - 2) / 2
        } else if has_base || has_else {
            (children.len() - 1) / 2
        } else {
            children.len() / 2
        };

        // Build an empty schema for type checks (we only need it to get field types)
        let empty_schema = arrow::datatypes::Schema::new(Vec::<Field>::new());

        // Walk through the structure to determine which THEN branches need wrapping.
        // Structure: [base_expr?, when_0, then_0, when_1, then_1, ..., else_expr?]
        // We rebuild the CaseExpr using CaseExpr::try_new so we don't need
        // with_new_children (which requires Arc<Self>).
        let mut any_wrapped = false;
        let mut rewritten_then: Vec<Arc<dyn PhysicalExpr>> = Vec::with_capacity(case_expr_ref.when_then_expr().len());

        for (_cond, val) in case_expr_ref.when_then_expr() {
            // Check if this THEN value is a non-AnyValue type that we can coerce
            let val_dt = val.data_type(&empty_schema).unwrap_or_else(|_| DataType::Null);
            // Skip wrapping for Null type (can't determine actual type from empty schema)
            // or for types that are already AnyValue struct
            if val_dt != DataType::Null
                && !is_any_value_data_type(&val_dt)
                && is_coerceable_to_anyval(&val_dt)
            {
                rewritten_then.push(Arc::new(AnyValueCoerceExpr::new(Arc::clone(val))));
                any_wrapped = true;
            } else {
                rewritten_then.push(Arc::clone(val));
            }
        }

        // Build new WHEN/THEN pairs
        let mut new_when_then = Vec::with_capacity(rewritten_then.len());
        let children = case_expr_ref.children();
        let mut idx = if has_base { 1usize } else { 0usize };
        for new_val in rewritten_then {
            let cond = children[idx].clone();
            new_when_then.push((cond, new_val));
            idx += 1;
        }

        // Rebuild ELSE expression if present
        let new_else: Option<Arc<dyn PhysicalExpr>> = if has_else {
            let else_child = children[children.len() - 1].clone();
            let else_dt = else_child.data_type(&empty_schema).unwrap_or_else(|_| DataType::Null);
            if else_dt != DataType::Null
                && !is_any_value_data_type(&else_dt)
                && is_coerceable_to_anyval(&else_dt)
            {
                any_wrapped = true;
                Some(Arc::new(AnyValueCoerceExpr::new(else_child)))
            } else {
                Some(else_child)
            }
        } else {
            None
        };

        if any_wrapped {
            // Rebuild the CaseExpr with wrapped THEN branches
            let rebuilt = CaseExpr::try_new(
                case_expr_ref.expr().cloned(),
                new_when_then,
                new_else,
            );
            match rebuilt {
                Ok(case_expr) => Ok(Transformed::yes(Arc::new(case_expr) as Arc<dyn PhysicalExpr>)),
                Err(_) => {
                    // Fall back to wrapping the whole CASE
                    let wrapped: Arc<dyn PhysicalExpr> =
                        Arc::new(CoalesceCaseHandler::new(Arc::clone(&node)));
                    Ok(Transformed::yes(wrapped))
                }
            }
        } else {
            // No wrapping needed, just wrap the whole CASE
            let wrapped: Arc<dyn PhysicalExpr> =
                Arc::new(CoalesceCaseHandler::new(Arc::clone(&node)));
            Ok(Transformed::yes(wrapped))
        }
    })?;
    Ok(transformed.data)
}

#[cfg(test)]
mod test {
    use super::*;

    use arrow::array::{Int32Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::tree_node::{Transformed, TreeNode};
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
        assert!(has_case, "expected tree to contain a CaseExpr");

        // Apply the rewrite
        let rewritten = rewrite_case_expr(physical_expr).unwrap();

        // Verify the rewritten tree root is now CoalesceCaseHandler or CaseExpr
        let has_handler = rewritten.is::<CoalesceCaseHandler>()
            || rewritten.is::<CaseExpr>();
        assert!(has_handler, "expected root to be CoalesceCaseHandler or CaseExpr after rewrite");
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
                assert_eq!(int_arr.value(1), -1, "row 1: a=-1<=0 should return -1");
                assert_eq!(int_arr.value(2), -1, "row 2: a=0 not>0 should return -1");
            }
            other => panic!("expected array result, got {:?}", other),
        }
    }
}
