// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Benchmarks for case-insensitive string equality strategies.
//!
//! Case-insensitive equals (`=~`) between two string arrays needs a kernel that folds
//! case before comparing. `eq_ignore_ascii_case` only folds ASCII and so loses Unicode
//! case pairs (for example `E-acute` vs `e-acute`); the strategies below trade that
//! speed for Unicode correctness. These benchmarks measured the cost of each so we could
//! pick one for the fix without guessing.
//!
//! Strategies compared:
//!   - ascii_kernel:            arrow `eq_ignore_ascii_case` (current; ASCII-only, buggy)
//!   - ilike:                   arrow `ilike` (what `=~` used before; Unicode simple fold via regex)
//!   - lowercase_eq:            lowercase both sides into new arrays, then plain `eq`
//!   - caseless_full:           `caseless::default_caseless_match_str` per element (Unicode full fold)
//!   - batch_ascii_or_caseless: test `is_ascii()` on the whole batch, then take the vectorized
//!                              `eq_ignore_ascii_case` kernel if both are ASCII, else one scalar
//!                              `caseless` loop (the strategy chosen for the fix)
//!
//! Each runs over two input shapes (all-ASCII and mixed Unicode) at several array sizes.
//!
//! Results (median time per call over the whole array; Apple Silicon, release + jemalloc).
//! "x" is the ratio to `ascii_kernel` at that size. Captured for posterity -- rerun with
//! `cargo bench --bench case_insensitive_eq` to refresh.
//!
//! ASCII input (common case, e.g. severity_text / event_name):
//!
//!   size | ascii_kernel | ilike        | lowercase_eq | caseless_full | batch_ascii_or_caseless
//!   -----+--------------+--------------+--------------+---------------+------------------------
//!     64 |   532 ns 1x  | 1.72 ms ~3200x |  1.96 us 3.7x |  2.88 us 5.4x |   557 ns ~1.0x (+1-2%)
//!   1024 |  6.94 us 1x  | 29.0 ms ~4100x | 28.7 us 4.1x  | 46.6 us 6.7x  |  7.05 us ~1.0x
//!   8192 |  55.1 us 1x  |  236 ms ~4300x |  278 us 5.0x  |  370 us 6.7x  |  55.9 us ~1.0x
//!
//! Unicode input (mixed ASCII + accented / non-Latin):
//!
//!   size | ascii_kernel  | lowercase_eq | caseless_full | batch_ascii_or_caseless
//!   -----+---------------+--------------+---------------+------------------------
//!     64 |   467 ns (buggy) |  3.19 us   |  3.32 us      |  3.36 us
//!   1024 |  5.32 us (buggy) | 47.5 us    | 51.2 us       | 51.3 us
//!   8192 |  41.7 us (buggy) |  380 us    |  412 us       |  415 us
//!
//! Takeaways:
//!   - ilike is ~3000-4300x the ASCII kernel (a Unicode regex compiled per element) --
//!     reverting `=~` to ilike is not viable regardless of correctness.
//!   - batch_ascii_or_caseless adds only ~1-2% on ASCII (the one-shot is_ascii scan) and is
//!     the fastest correct option on Unicode (no per-element String allocation), paying the
//!     scalar caseless cost only when a batch actually contains non-ASCII.
//!   - ascii_kernel is "fast" on the Unicode input only because it is wrong there: it folds
//!     ASCII bytes and skips the non-ASCII case pairs entirely.

use arrow::array::{BooleanArray, StringArray};
use arrow::compute::kernels::cmp::eq;
use arrow::compute::{eq_ignore_ascii_case, ilike};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

#[cfg(not(windows))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(windows))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

/// ASCII templates whose left/right differ only by case, with a few non-matches mixed in.
const ASCII_PAIRS: &[(&str, &str)] = &[
    ("INFO", "info"),
    ("Error", "ERROR"),
    ("Warning", "warning"),
    ("DEBUG", "debug"),
    ("trace", "TRACE"),
    ("Fatal", "fatal"),
    ("payment_service", "PAYMENT_SERVICE"),
    ("user.login", "USER.LOGIN"),
    ("notamatch", "different"),
    ("alpha", "beta"),
];

/// Mixed templates: some pure ASCII, some with accented / non-Latin characters that only
/// a Unicode-aware fold will match.
const UNICODE_PAIRS: &[(&str, &str)] = &[
    ("INFO", "info"),
    ("\u{00C9}v\u{00E9}nement", "\u{00E9}v\u{00E9}nement"), // E-acute vs e-acute
    ("Stra\u{00DF}e", "stra\u{00DF}e"),                     // eszett
    ("\u{0391}\u{03BB}\u{03C6}\u{03B1}", "\u{03B1}\u{03BB}\u{03C6}\u{03B1}"), // Greek Alpha vs alpha
    ("CAF\u{00C9}", "caf\u{00E9}"),                         // E-acute
    ("M\u{00DC}NCHEN", "m\u{00FC}nchen"),                   // U-umlaut
    ("\u{0414}\u{041E}\u{041C}", "\u{0434}\u{043E}\u{043C}"), // Cyrillic DOM vs dom
    ("notamatch", "different"),
    ("Error", "ERROR"),
    ("\u{00D1}ANDU", "\u{00F1}andu"), // N-tilde
];

fn build_arrays(pairs: &[(&str, &str)], size: usize) -> (StringArray, StringArray) {
    let left = StringArray::from_iter_values((0..size).map(|i| pairs[i % pairs.len()].0));
    let right = StringArray::from_iter_values((0..size).map(|i| pairs[i % pairs.len()].1));
    (left, right)
}

// --- Candidate implementations ---

fn run_ascii_kernel(l: &StringArray, r: &StringArray) -> BooleanArray {
    eq_ignore_ascii_case(l, r).expect("ascii kernel")
}

fn run_ilike(l: &StringArray, r: &StringArray) -> BooleanArray {
    ilike(l, r).expect("ilike")
}

fn run_lowercase_eq(l: &StringArray, r: &StringArray) -> BooleanArray {
    let ll: StringArray = l.iter().map(|v| v.map(str::to_lowercase)).collect();
    let rl: StringArray = r.iter().map(|v| v.map(str::to_lowercase)).collect();
    eq(&ll, &rl).expect("eq")
}

fn run_caseless_full(l: &StringArray, r: &StringArray) -> BooleanArray {
    l.iter()
        .zip(r.iter())
        .map(|(a, b)| match (a, b) {
            (Some(a), Some(b)) => Some(caseless::default_caseless_match_str(a, b)),
            _ => None,
        })
        .collect()
}

/// Whole-array dispatch: test ASCII once over each backing buffer, then take either the
/// vectorized `eq_ignore_ascii_case` kernel for the whole batch or a single scalar
/// `caseless` loop. Avoids any per-element ASCII branch.
fn run_batch_ascii_or_caseless(l: &StringArray, r: &StringArray) -> BooleanArray {
    if l.is_ascii() && r.is_ascii() {
        eq_ignore_ascii_case(l, r).expect("ascii kernel")
    } else {
        l.iter()
            .zip(r.iter())
            .map(|(a, b)| match (a, b) {
                (Some(a), Some(b)) => Some(caseless::default_caseless_match_str(a, b)),
                _ => None,
            })
            .collect()
    }
}

fn verify_strategies() {
    for (shape, pairs) in [("ascii", ASCII_PAIRS), ("unicode", UNICODE_PAIRS)] {
        let (l, r) = build_arrays(pairs, pairs.len());
        let results: &[(&str, BooleanArray)] = &[
            ("ascii_kernel", run_ascii_kernel(&l, &r)),
            ("ilike", run_ilike(&l, &r)),
            ("lowercase_eq", run_lowercase_eq(&l, &r)),
            ("caseless_full", run_caseless_full(&l, &r)),
            ("batch_ascii_or_caseless", run_batch_ascii_or_caseless(&l, &r)),
        ];
        eprintln!("== {shape} ==");
        for (name, out) in results {
            let bits: String = (0..out.len())
                .map(|i| if out.value(i) { '1' } else { '0' })
                .collect();
            eprintln!("  {name:>20}: {bits}");
        }
    }
}

fn bench_shape(c: &mut Criterion, shape: &str, pairs: &[(&str, &str)], sizes: &[usize]) {
    let mut group = c.benchmark_group(format!("case_insensitive_eq/{shape}"));

    for &size in sizes {
        let (l, r) = build_arrays(pairs, size);
        let _ = group.throughput(Throughput::Elements(size as u64));

        let strategies: &[(&str, fn(&StringArray, &StringArray) -> BooleanArray)] = &[
            ("ascii_kernel", run_ascii_kernel),
            ("ilike", run_ilike),
            ("lowercase_eq", run_lowercase_eq),
            ("caseless_full", run_caseless_full),
            ("batch_ascii_or_caseless", run_batch_ascii_or_caseless),
        ];

        for (name, f) in strategies {
            let id = BenchmarkId::new(*name, size);
            let _ = group.bench_with_input(id, &size, |b, _| {
                b.iter(|| std::hint::black_box(f(&l, &r)));
            });
        }
    }

    group.finish();
}

fn bench_case_insensitive_eq(c: &mut Criterion) {
    if std::env::var("CIEQ_VERIFY").is_ok() {
        verify_strategies();
    }

    let sizes = [64, 1024, 8192];
    bench_shape(c, "ascii", ASCII_PAIRS, &sizes);
    bench_shape(c, "unicode", UNICODE_PAIRS, &sizes);
}

criterion_group!(benches, bench_case_insensitive_eq);
criterion_main!(benches);
