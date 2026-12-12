# Performance

`aq` is faster than jq, gojq, and jaq on every real-data workload in the
benchmark suite: across all 100 pairs it takes **0.23x jq's time**, **0.16x
gojq's**, and **0.31x jaq's** (beating jq in 97/100 pairs — including all 93/93
small, medium, and large record cases — gojq in 98/98, and jaq in 100/100, with
zero output mismatches). Large JSONL, CSV, TSV, YAML, and top-level JSON array
workloads parallelize across every core, running 6 to 17 times faster than
single-threaded tools. Format conversion is 9.7 to 296 times faster than yq,
dasel, and Miller. Process startup (`-n 1`) is ~1.7 ms — faster than gojq, jaq,
and yq and within ~0.2 ms of jq. All numbers were measured on one shared
48-thread Linux machine (WSL2), so expect 5 to 15% noise between runs.

The dev shell (`default.nix`) provides every tool compared here: jq, gojq,
jaq, yq, dasel, Miller, hyperfine, perf, and GNU time.

## Benchmark suite

`scripts/large_benchmark.py` generates seeded datasets (1k, 20k, and 150k
records as JSON, JSONL, CSV, YAML, and TOML, plus deeply nested documents) and
times about 40 cases against jq 1.8.2, gojq, jaq, yq, and optionally a jq
master build. Every aq result is checked against jq's output; the other tools
are timed only. The full tables, with peak memory, are in
[`benchmarks/large-benchmark.md`](https://github.com/jpetrucciani/aq/blob/main/benchmarks/large-benchmark.md)
(1k, 20k, and fixed cases) and
[`benchmarks/large-benchmark-150k.md`](https://github.com/jpetrucciani/aq/blob/main/benchmarks/large-benchmark-150k.md).

```bash
cargo build --release
python3 scripts/large_benchmark.py --sizes small,medium,-
python3 scripts/large_benchmark.py --sizes large \
  --json-out benchmarks/large-benchmark-150k.json \
  --markdown-out benchmarks/large-benchmark-150k.md
```

Each run takes 2 to 3 minutes. `--only` narrows the cases, and
`--jq-master-binary` adds a jq master column.

| Size | Pairs | aq/jq | aq/gojq | aq/jaq |
| ---- | ----: | ----: | ------: | -----: |
| small (1k records, ~0.4 MB) | 42 | 0.47x | 0.32x | 0.60x |
| medium (20k records, ~7 MB) | 42 | 0.11x | 0.09x | 0.18x |
| large (150k records, ~55 MB) | 9 | 0.10x | 0.08x | 0.13x |
| startup and deep nesting | 7 | 0.66x | 0.32x | 0.61x |
| **all** | **100** | **0.23x** | **0.16x** | **0.31x** |

Ratios are geometric means; below `1.00x` means aq is faster. aq was faster
than jq in 97 of 100 pairs (all 93/93 small, medium, and large record pairs),
than gojq in all 98 pairs it could run (gojq has no `-S`), and than jaq in all
100 pairs, with zero output mismatches. Against yq, on the 31 pairs yq could
run, aq took `0.10x` the time (`0.03x` on 20k YAML).

The biggest wins over jq are `walk` (`0.01x`), `with_entries` (`0.02x`),
`split_join` and counting scalar paths (`0.05x`), `select_count` and
`interpolation` on 150k records (`0.06x`), `to_from_entries`, `test_regex`, and
`ascii_downcase` (`0.06x`), and `length` and `csv_to_json` on 150k records
(`0.07x`). The only 3 cases slower than jq are startup-bound by 0.1 to 0.2 ms:
`-n 1` (`1.09x`), tiny input (`1.16x`), and `deep_object_identity` (`1.03x`).

## Format conversion

The `format_benchmark` shell script runs hyperfine on the 20k-record datasets
(run the benchmark suite once first to generate them) and writes
[`benchmarks/format-benchmark.md`](https://github.com/jpetrucciani/aq/blob/main/benchmarks/format-benchmark.md).
It is timing only; CSV shapes differ, since aq reads rows as arrays and the
others as objects.

| Case | aq | jq | gojq | jaq | yq | dasel | Miller |
| ---- | -: | -: | ---: | --: | -: | ----: | -----: |
| startup (`-n 1`) | 1.8ms | 1.7ms | 2.2ms | 1.8ms | 4.4ms | | |
| JSONL select | 7.8ms | 57.5ms | 125.6ms | 48.5ms | | | 138.5ms |
| JSON to YAML | 26.0ms | | | | 836.0ms | 1.18s | |
| YAML to JSON | 22.6ms | | | | 681.9ms | 840.9ms | |
| TOML to JSON | 53.3ms | | | | 15.8s | 542.5ms | |
| CSV to JSON | 6.5ms | | | | 1.31s | 303.4ms | 63.2ms |

## Before and after

What the `0.3.0` optimization rounds changed on the 20k-record (7 MB) dataset.
"Before" is the pre-optimization baseline; "Now", jq, and jaq are medians from
the latest `large_benchmark.py` run.

| Case | Query | Before | Now | jq 1.8.2 | jaq 3.2 |
| ---- | ----- | -----: | --: | -------: | ------: |
| parse (`length`) | `length` | 73ms | 9.0ms | 83.9ms | 46.5ms |
| compact | `-c .` | 102ms | 23.3ms | 158ms | 77.0ms |
| sort keys | `-S -c .` | 214ms | 24.0ms | 181ms | 81.1ms |
| reduce into object | `reduce .[] as $r ({}; .[$r.addr.city] += 1)` | 119ms | 27.1ms | 138ms | 57.9ms |
| tostring | `.[] \| .addr \| tostring` | 117ms | 12.5ms | 119ms | 58.9ms |
| arithmetic | `map(.age * 2 + .score / 3 - 1)` | 97ms | 11.8ms | 110ms | 59.0ms |
| group_by | `group_by(.addr.city) \| map(...)` | 106ms | 24.7ms | 132ms | 88.1ms |
| walk | `walk(if type == "string" then ascii_downcase else . end)` | 206ms | 22.7ms | 1.89s | 692ms |
| JSONL select | `select(.age > 60) \| .id` | 48ms | 9.3ms | 59.2ms | 48.3ms |
| deep round trip | `map(tojson \| fromjson)` on 1,000-deep trees | 290ms | 34.9ms | 211ms | 109ms |
| startup | `-n 1` | 1.5ms | 1.7ms | 1.6ms | 2.1ms |

On the 150k-record datasets (55 MB JSON/JSONL, 18 MB CSV):

- JSONL `select(.age > 60) | .id`: **34.0ms** (vs jaq 342ms, jq 423ms) at 132 MB
  RSS; `--line-stream` runs single-threaded in **89.4ms** at **14 MB** RSS.
- JSON array `[.[] | select(.age > 50 and .active)] | length`: **44.8ms** at
  97 MB RSS (vs jaq 586ms, jq 762ms / 454 MB).
- JSON array `interpolation`: **58.3ms** at 136 MB RSS (vs jaq 785ms, jq 909ms
  / 461 MB).
- JSON array `length`: **42.5ms** at 67 MB RSS (vs jaq 417ms, jq 591ms /
  452 MB).
- CSV to JSON: **17.9ms** (vs jq 274ms, jaq 309ms).

## What makes it fast

- **mimalloc.** The global allocator is mimalloc, which halves the time of
  allocation-heavy work such as parsing and object construction.
- **Fast startup path.** Common CLI invocations (`-n`, `-c`, `-r`, `-S`, `-p`,
  `-o`, positional files) bypass full `clap` parser construction, and small
  non-recursive queries run directly on the main thread instead of spawning the
  256 MiB worker stack.
- **Multi-core parallelism across formats.**
  - *JSONL, CSV, and TSV* over 2 MiB split on whole-record boundaries (using
    quote-parity `memchr` scanning for CSV) and evaluate across every core in
    exact input order.
  - *Top-level JSON arrays* over 1 MiB split on depth-1 `,` boundaries with
    SIMD `memchr` string skipping so `map(...)`, `.[] | ...`, `[.[] | ...] |
    length`, and `walk(...)` parse and evaluate in parallel.
  - *YAML* inputs over 1 MiB without anchors/aliases split on column-0 `- `
    sequences and `---` document boundaries across cores.
  - *Output serialization* parallelizes formatting of large top-level JSON and
    YAML arrays across cores.
- **Field-projected JSON parsing.** When a query on JSONL or a top-level JSON
  array only reads a static set of top-level keys (such as `select(.age > 60) |
  .id` or `map({id, name, city: .addr.city})`), `FastJsonParser` validates
  unreferenced fields in place with zero allocations instead of constructing
  unused subtrees.
- **Compact values and inline keys.** `Value` is capped at 32 bytes, arrays and
  objects are reference-counted (`Arc`) with copy-on-write mutation, and object
  keys use inline `CompactString` (keys up to 24 bytes store no heap allocation)
  hashed with `foldhash`.
- **Direct parsers for every format.**
  - *JSON:* Hand-rolled `FastJsonParser` with 256-byte LUT string scanning,
    reusable scratch buffers, direct `CompactString` keys, and zero-alloc strict
    RFC 8259 validation.
  - *YAML:* Pure-Rust `#![forbid(unsafe_code)]` event parser (`granit-parser`)
    streaming straight into `Value` with zero `unsafe-libyaml` dependency.
  - *TOML:* Direct push-based `toml_parser` event decoder writing straight into
    `Value` without an intermediate `DeTable`.
  - *CSV / TSV:* Streaming `memchr` row parsers with zero intermediate row
    allocation.
- **Direct JSON and YAML serializers.** Output writes straight into reusable
  `Vec<u8>` buffers with `itoa`, `zmij`, 256-byte escape LUTs, and scratch
  key-sorting (`-S`) without cloning value trees or going through `serde`
  formatters.
- **Fused & streaming query fast paths.** Top-level JSON arrays stream one
  element at a time for `length`, `first(.[] | ...)`, `limit(N; .[] | ...)`,
  and `[.[] | ...] | length` (still validating the full JSON tail for strict
  jq error compatibility); `[expr] | length` counts without materializing an
  array; `[paths] | length` / `[paths(f)] | length` count directly without
  allocating path arrays; and static `del(.a, .b)` mutates objects in one pass.
- **Cheap scopes & in-place accumulation.** Variables live in a persistent list
  and function bodies/arguments are shared, so bindings and calls copy pointers.
  When `+` owns an unshared left operand, it extends in place so `reduce`
  accumulators run in linear time.
- **No teardown.** Inputs and results larger than 1 MB are left for the OS to
  reclaim at exit instead of being freed piece by piece.

Calls in tail position run in the caller's loop instead of on a new stack frame,
so `def f: if . == 0 then . else (. - 1 | f) end; 50000 | f` takes ~7 ms (jq
9 ms, jaq 12 ms). Other recursion costs about 3 KB of stack per level.

## jq's test corpus

`scripts/jq_upstream_benchmark.py` times every harvested jq success case that
both tools pass, one warmup and three measured runs each. Raw results are in
[`benchmarks/jq-upstream-benchmark.md`](https://github.com/jpetrucciani/aq/blob/main/benchmarks/jq-upstream-benchmark.md)
and the matching `.json` file (measured on `aq 0.2.0` before the `0.3.0` fast
startup path).

```bash
python3 scripts/jq_upstream_benchmark.py \
  --jq-binary "$PWD/tmp/jq-master/build/install-pure/bin/jq"
```

Use an absolute jq path; the harness changes directories while it runs module
cases. The comparison binary is a local jq master build (`69785bf`).

| Metric | Value |
| ------ | ----: |
| Harvested cases | 908 |
| Compared | 862 |
| aq faster / jq faster / about equal | 9 / 834 / 19 |
| Sum of medians, jq / aq | 1.640s / 2.203s |
| Median aq/jq | 1.37x |
| Geometric mean aq/jq | 1.37x |

Most of these cases take 1 to 3 ms, so process startup decides them, and this
is where mimalloc's startup cost shows: before it, the same corpus measured
0.93x to 0.99x. The harness runs inside the dev shell, whose large environment
also makes mimalloc's scan for `MIMALLOC_*` options slower than in a typical
shell. 46 cases are uncomparable, mostly because the local jq build predates
newer upstream tests and fails them as well.

The heavy cases still favor aq, for example a `strptime`/`mktime`/`strftime`
round trip over 24,455 dates; see the report for the full list.
