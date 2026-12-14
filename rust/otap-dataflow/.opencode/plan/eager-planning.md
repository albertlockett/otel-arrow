# Eager Query Planning at Config Time (Issue #1634)

## Problem

The query engine's `Pipeline` struct plans queries lazily — on the first `execute()` call, not at construction time. This means errors like invalid field references (`set name = 42` on a string column, or referencing a column that doesn't exist) are not caught until the first batch of telemetry flows through the pipeline. The `TransformProcessor` has a TODO comment acknowledging this on line 13 (`mod.rs`) and lines 224-226 (`mod.rs`).

**Impact:** Users deploy a pipeline with a bad query, see no error, and only discover the problem when the first batch arrives (potentially after hours of telemetry).

## Root Cause

`Pipeline::try_new()` creates the struct with `planned_pipeline: None` and only calls `Pipeline::new_with_options()` which stores the AST without any planning. The actual planning happens inside `execute_with_state()` at line 458:

```rust
if self.planned_pipeline.is_none() {
    let session_ctx = Self::create_session_context();
    let planner = PipelinePlanner::new(RecordType::Signal(...), &self.options.node_bindings)
        .with_filter_attribute_keys_case_sensitive(...);
    let stages = planner.plan_stages(&self.pipeline_definition, &session_ctx, &otap_batch)?;
    // ...
    self.planned_pipeline = Some(PlannedPipeline::new(stages, session_ctx));
}
```

The `planner.plan_stages()` method takes an `OtapArrowRecords` batch as its third parameter (documented as "The first batch, used to extract schemas for planning"). The batch is needed to register a `StreamingTable` in DataFusion, which requires a schema. At config time there is no data batch, so there is no schema to pass.

## Key Insight: Synthetic Batches

The OTAP schema is **deterministic per signal type** — column names and types are fixed by the protocol definition, not by the actual data. A synthetic `RecordBatch` with the correct schema but zero rows will produce the **exact same** `ExecutionPlan` as a real batch with the same schema. The planning result (stages + session context) is cached and reused at runtime via `RecordBatchPartitionStream::update_batch()`, which only swaps the data being read.

The only constraint is `DataFusionPipelineStage::execute()` line 237: it compares `rb.schema_ref() != self.record_batch_stream.schema()` and returns `NotYetSupportedError` if they differ. This is fine for eager planning as long as the synthetic batch schema matches the runtime batch schema (which it will, since both derive from the same protocol definition).

## Solution Overview

1. Add a `build_synthetic_batch()` helper on `Pipeline` that creates an empty OTAP batch with the correct schema for a known signal context.
2. Add a `try_plan()` method that validates and plans using a synthetic batch.
3. Modify `try_new()` to call `try_plan()` eagerly for single-signal pipelines (where the signal type is known from the query source keyword).
4. For `SignalContext::All` (e.g. `signals | ...`), the signal type is genuinely unknown at config time — keep lazy planning as fallback.
5. Remove the TODO comments from `transform_processor/mod.rs`.

## Files to Modify

| File | What |
|---|---|
| `crates/query-engine/src/pipeline.rs` | Add `build_synthetic_batch()` and `try_plan()` to `Pipeline`; modify `try_new()` to call `try_plan()` |
| `crates/core-nodes/src/processors/transform_processor/mod.rs` | Remove TODO comments at lines 13 and 224-226 |
| (tests) | Add tests verifying eager validation catches bad queries |

## Detailed Changes

### Change 1: Add `build_synthetic_batch()` to `Pipeline`

**File:** `crates/query-engine/src/pipeline.rs` (near line 520, after `create_session_context()`)

Add a new method on `impl Pipeline`:

```rust
/// Build a synthetic OTAP batch with the correct schema for the known signal context,
/// but zero rows. Used for eager validation at config time.
///
/// Returns an error if the signal context is `All` (signal type unknown at config time).
fn build_synthetic_batch(&self) -> Result<OtapArrowRecords> {
    match &self.options.signal_context {
        SignalContext::All => Err(Error::InvalidPipelineError {
            cause: "cannot eagerly validate: signal context is 'All', \
                    actual signal type unknown until runtime".into(),
            query_location: None,
        }),
        SignalContext::Single(SignalKind::Logs) => {
            let schema = /* construct logs OTAP schema */;
            let batch = RecordBatch::new_empty(schema);
            let mut records = OtapArrowRecords::default();
            records.set(ArrowPayloadType::Logs, batch)?;
            Ok(records)
        }
        SignalContext::Single(SignalKind::Metrics(_)) => {
            let schema = /* construct metrics OTAP schema */;
            let batch = RecordBatch::new_empty(schema);
            let mut records = OtapArrowRecords::default();
            records.set(ArrowPayloadType::Metrics, batch)?;
            Ok(records)
        }
        SignalContext::Single(SignalKind::Traces) => {
            let schema = /* construct traces OTAP schema */;
            let batch = RecordBatch::new_empty(schema);
            let mut records = OtapArrowRecords::default();
            records.set(ArrowPayloadType::Traces, batch)?;
            Ok(records)
        }
    }
}
```

**How to build the schema:** Use the same constants and arrow types that the runtime batch creation uses. Look at how tests construct `OtapArrowRecords` batches (e.g. lines 658-694 in the test module) to understand what columns each payload type needs. Key constants are in `otel_arrow_dfe_pdata::schema::consts` (e.g. `consts::SEVERITY_TEXT`). The schema construction should match what happens in `otel_arrow_dfe_pdata` when it converts OTLP messages to OTAP format.

### Change 2: Add `try_plan()` to `Pipeline`

**File:** `crates/query-engine/src/pipeline.rs` (after `build_synthetic_batch()`)

```rust
/// Eagerly validate and plan the pipeline using a synthetic batch.
///
/// This is called from `try_new` to catch errors at config time rather than
/// at the first batch. For `SignalContext::All` (e.g. "signals | ..."),
/// eager planning is skipped since the actual signal type is unknown until runtime.
pub fn try_plan(&mut self) -> Result<()> {
    let session_ctx = Self::create_session_context();
    let synthetic_batch = self.build_synthetic_batch()?;
    let planner = PipelinePlanner::new(
        RecordType::Signal(self.options.signal_context.clone()),
        &self.options.node_bindings,
    )
    .with_filter_attribute_keys_case_sensitive(
        self.options.filter_attribute_keys_case_sensitive,
    );
    let stages = planner.plan_stages(
        &self.pipeline_definition,
        &session_ctx,
        &synthetic_batch,
    )?;

    // If scoped to a concrete metric type, wrap in metric-type filter
    // (same logic as execute_with_state lines 471-482)
    if let SignalContext::Single(SignalKind::Metrics(MetricTypeContext::Single(
        metric_type,
    ))) = &self.options.signal_context
    {
        stages = Self::wrap_in_metric_type_filter(stages, *metric_type)?;
    }

    self.planned_pipeline = Some(PlannedPipeline::new(stages, session_ctx));
    Ok(())
}
```

### Change 3: Modify `try_new()` to eagerly plan

**File:** `crates/query-engine/src/pipeline.rs` (line 371)

Change:

```rust
pub fn try_new(pipeline_definition: PipelineExpression) -> Result<Self> {
    let signal_context = SignalContext::try_infer(&pipeline_definition)?;
    let options = PipelineOptions {
        signal_context,
        ..Default::default()
    };
    Ok(Self::new_with_options(pipeline_definition, options))
}
```

To:

```rust
pub fn try_new(pipeline_definition: PipelineExpression) -> Result<Self> {
    let signal_context = SignalContext::try_infer(&pipeline_definition)?;
    let options = PipelineOptions {
        signal_context,
        ..Default::default()
    };
    let mut pipeline = Self::new_with_options(pipeline_definition, options);
    // Eagerly validate the pipeline expression at config time.
    // SignalContext::All is skipped because the actual signal type
    // is unknown until runtime.
    if !matches!(&pipeline.options.signal_context, SignalContext::All) {
        pipeline.try_plan()?;
    }
    Ok(pipeline)
}
```

### Change 4: No changes to `execute_with_state()` needed

The existing lazy planning fallback in `execute_with_state()` (lines 457-484) will naturally handle `SignalContext::All` pipelines where `try_plan()` cannot run. For single-signal pipelines, `planned_pipeline` is already set by `try_new()`, so the `if self.planned_pipeline.is_none()` guard will skip planning — exactly the desired behavior.

No changes needed to this method.

### Change 5: Remove TODO comments from transform processor

**File:** `crates/core-nodes/src/processors/transform_processor/mod.rs`

Remove TODO at line 13:
```
/// ToDo: Detect unsupported pipelines at config time instead of run time.
```

Remove TODO block at lines 224-226:
```rust
// TODO: it would be nice if we could validate that the pipeline expr is supported by the
// query engine here. Currently, validation happens lazily when the first batch is seen.
// https://github.com/open-telemetry/otel-arrow/issues/1634
```

## What Gets Validated Eagerly vs. Lazily

| Validation | Eager? | Why |
|---|---|---|
| Unrecognized source keyword (`bogus \| ...`) | Yes | `SignalContext::try_infer()` already eager |
| Invalid syntax | Yes | Parser already eager |
| Unsupported operator (e.g. `scale_metric` on logs) | Yes | `plan_stages` validates via `supports_exec_on()` |
| Type-incompatible expressions (e.g. `set name = 42` on string) | Yes | `ExprPlanner` + DataFusion catch it |
| Invalid field/column references | Yes | Column names resolved against schema |
| `SignalContext::All` queries (`signals \| ...`) | No | Actual signal type unknown until first batch |

## Test Plan

### New tests in `crates/query-engine/src/pipeline.rs`

1. **`test_eager_validation_catches_invalid_operator`** — Parse a query with an unsupported operator (e.g. `logs | scale_metric 2`) and verify `Pipeline::try_new()` returns an error.

2. **`test_eager_validation_catches_invalid_expression`** — Parse a query with a type error (e.g. `logs | extend instrumentation_scope.name = 42`) and verify `Pipeline::try_new()` returns an error.

3. **`test_eager_validation_allows_valid_query`** — Parse a valid query and verify `Pipeline::try_new()` succeeds.

4. **`test_eager_validation_skipped_for_signal_context_all`** — Parse `signals | where true` and verify `Pipeline::try_new()` succeeds but `planned_pipeline` is still `None` (lazy planning deferred).

5. **`test_lazy_planning_fallback_for_signal_context_all`** — Verify that after `try_new()` with `SignalContext::All`, the first `execute()` call plans and runs correctly.

### New test in `crates/core-nodes/src/processors/transform_processor/mod.rs`

6. **`test_invalid_pipeline_is_config_time_error`** — Create a processor with an invalid query (e.g. one with a type error that would previously only fail at runtime) and verify the constructor returns an error.

### Updated existing tests

The existing test `test_unparsable_query_is_config_time_error` (line 933) already validates config-time parsing errors. After this change, semantic errors should also be config-time errors — existing tests should continue to pass.

## Risks & Mitigations

| Risk | Severity | Mitigation |
|---|---|---|
| Schema mismatch between synthetic and runtime batch | Low | Both derive from the same OTAP protocol constants. Schema is deterministic per signal type. |
| Extra planning cost at startup | Low | Only for `Single` signal context (most common case). `SignalContext::All` remains lazy. |
| Synthetic batch construction is error-prone | Medium | Extract schema constants from existing runtime code paths. Consider helper functions if the schema is complex. If schema construction is too involved, this plan should be re-evaluated. |
| `wrap_in_metric_type_filter()` needs access to pipeline internals | Low | It's already a `pub(crate)` method on `Pipeline`, accessible from `try_plan()`. |

## Implementation Order

1. **Read and understand** how tests construct `OtapArrowRecords` batches (lines 658-694 in `pipeline.rs` test module, plus helper functions like `to_otap_logs`, `to_otap_metrics`) to understand what columns each schema needs.
2. **Implement `build_synthetic_batch()`** on `Pipeline`. This is the hardest step — constructing an empty batch with the correct Arrow schema.
3. **Implement `try_plan()`** on `Pipeline`.
4. **Modify `try_new()`** to call `try_plan()` eagerly.
5. **Run `cargo check`** to verify compilation.
6. **Run existing tests** to verify no regressions.
7. **Add new tests** for eager validation.
8. **Remove TODO comments** from `transform_processor/mod.rs`.
9. **Run full check** (`cargo xtask check`) before finalizing.

## Acceptance Criteria

- [ ] `Pipeline::try_new()` validates queries eagerly for single-signal contexts
- [ ] Invalid queries fail at construction time (not at first batch)
- [ ] `SignalContext::All` pipelines continue to work with lazy planning
- [ ] All existing tests pass
- [ ] New tests cover eager validation
- [ ] TODO comments removed from transform processor
