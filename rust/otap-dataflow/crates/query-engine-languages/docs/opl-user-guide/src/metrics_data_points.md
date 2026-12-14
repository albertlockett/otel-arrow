# Metrics Data Points

These operators operate on individual metric data points within a metrics
stream. They are used to filter, modify, or scale the numeric values that
underlie each metric.

## Nested data point pipelines (`apply data_points`)

The `apply data_points` operator opens a nested pipeline that processes each
individual data point inside every metric. Inside the nested pipeline you can
use `where` to filter data points, `set` to modify data point fields or
attributes, and `drop` to discard them.

```text
// keep only data points with flags above 5
metrics | apply data_points {
    where flags > 5
}
```

`apply data_points` works on all metric types -- Gauge, Sum, Histogram,
ExponentialHistogram, and Summary. Child data associated with each data point
(exemplars, exemplar attributes, data point attributes) is preserved for
kept rows and removed for dropped rows.

### Filtering data points

Use `where` inside `apply data_points` to keep only the data points that
match a predicate. The predicate can reference data point fields, data point
attributes, or any expression:

```text
// keep data points where a specific attribute equals 5
metrics | apply data_points {
    where attributes["x"] == 5
}
```

```text
// keep data points where a nested attribute matches
metrics | apply data_points {
    where attributes["complex"]["x"] == 5
}
```

```text
// keep data points matching a compound predicate
metrics | apply data_points {
    where attributes["x"] == 5 and attributes["y"] == 6
}
```

```text
// keep data points where an attribute is absent
metrics | apply data_points {
    where attributes["missing_key"] == null
}
```

Any combination of OPL operators is supported inside the nested pipeline,
including `|` chains and nested `if` blocks:

```text
// chain operators inside the nested pipeline
metrics | apply data_points {
    where attributes["environment"] == "production" |
    set attributes["critical"] = true
}
```

```text
// use conditional logic inside the nested pipeline
metrics | apply data_points {
    if (flags > 10) {
        set attributes["high_flags"] = true
    }
}
```

### Modifying data points

Use `set` inside `apply data_points` to assign values to data point fields or
attributes:

```text
// assign a constant to a data point field
metrics | apply data_points {
    set flags = 5
}
```

```text
// assign a data point field from another field (across all types that support it)
metrics | apply data_points {
    set start_time_unix_nano = time_unix_nano
}
```

```text
// assign a data point field from a data point attribute
gauges | apply data_points {
    set int_value = attributes["x"]
}
```

```text
// create or update a data point attribute from a constant
metrics | apply data_points {
    set attributes["new_attr"] = "value"
}
```

```text
// create a data point attribute from another attribute
metrics | apply data_points {
    set attributes["x"] = attributes["y"]
}
```

```text
// create a data point attribute from a complex expression
metrics | apply data_points {
    set attributes["computed"] = attributes["y"] + attributes["z"]
}
```

```text
// create a data point attribute from a field join
metrics | apply data_points {
    set attributes["tagged"] = join(".", attributes["name"], flags as String)
}
```

```text
// update a nested attribute path
metrics | apply data_points {
    set attributes["complex"]["child"]["name"] = "updated"
}
```

### Dropping data points

Use `drop` inside `apply data_points` to discard all data points:

```text
// drop all data points from every metric
metrics | apply data_points {
    drop
}
```

This leaves the metric records in place but removes their data point batches
and all associated child batches (exemplars, attributes, exemplar attributes).

### Source-scoped data point operations

You can target specific metric types using sources such as `gauges`, `sums`,
`histograms`, `exponential_histograms`, and `summaries`. When you do so,
field names that only exist on certain data point types can be used without
error:

```text
// int_value only exists on NumberDataPoint (Gauge and Sum)
gauges | apply data_points {
    set int_value = attributes["target"]
}
```

## Metric scaling (`scale_metric`)

The `scale_metric` operator multiplies all numeric values in every metric data
point by a scalar multiplier. You can also optionally replace the metric unit:

```text
// multiply all values by 2; keep existing unit
metrics | scale_metric 2

// multiply all values by 0.5 and replace the unit
metrics | scale_metric 0.5 "meters"
```

`scale_metric` supports the following metric types:

- **Gauge** -- scales `int_value` and `double_value`, plus exemplar values
- **Sum** -- scales `int_value` and `double_value`
- **Histogram** -- scales `sum`, `min`, `max`, `explicit_bounds`, and
  exemplar values; counts and bucket counts are preserved unchanged
- **Summary** -- scales `sum` and quantile values; count and quantile
  coordinates (percentiles) are preserved unchanged

`scale_metric` does **not** support ExponentialHistogram because arbitrary
scaling is not exact for exponential bucket encoding. Attempting to scale an
ExponentialHistogram metric will produce an execution error.

The multiplier must be finite and greater than zero. Non-positive, infinite,
or NaN values are rejected.

### Selective scaling

Combine `scale_metric` with `if` to scale only selected metrics:

```text
// scale only the "request.duration" metric, keep others unchanged
metrics | if (name == "request.duration") {
    scale_metric 0.001 "seconds"
}
```

### Integer saturation

When scaling integer values, results that exceed the 64-bit integer range
saturate at `i64::MAX` or `i64::MIN` rather than wrapping.
