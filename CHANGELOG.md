# Changelog

All notable changes to `aq` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.0] - 2026-12-12

### Added

- **Pure-Rust YAML Parser & Direct Block Emitter** (`src/value.rs`, `src/format.rs`):
  - Replaced `serde_yaml_ng` (`unsafe-libyaml`) with `granit-parser` and a direct `Vec<u8>` YAML 1.2 block serializer — 100% pure Rust with zero `unsafe` in `src/`.
  - Added parallel YAML parsing for large anchor-free block sequences and `---` multi-document streams.
- **Direct TOML Decoder & Field-Projected JSON/JSONL Parsing** (`src/value.rs`, `src/query.rs`, `src/format.rs`):
  - Added a direct push-based `toml_parser` decoder bypassing intermediate `DeTable` allocations (falling back to `toml::Deserializer` for full diagnostics on syntax errors).
  - Added conservative static field projection for JSON/JSONL queries so unneeded object fields are skipped during parsing instead of materialized.
  - Added parallel top-level JSON array evaluation (`length`, `map`, streaming `.[]`, `walk`) and parallel JSON/YAML serialization for large arrays.
  - Added a zero-allocation static `del(.a, .b, .c.d)` fast path and `CompactString`-backed value strings.
- **CLI Ergonomics & Shell Completion Hints** (`src/app.rs`, `src/format.rs`):
  - Added `clap` `ValueHint`s (`FilePath`, `DirPath`, `Other`) so generated completions suggest files and directories appropriately (e.g. `_files` / `_files -/` in zsh).
  - Added `--completions` (`--generate-completions`), `--color` (`--color-output`), `yml` (`yaml`), and `ndjson` (`jsonl`) CLI aliases.
  - Added Levenshtein flag typo suggestions, `--seq` parity in `--line-stream` and `--starlark`, and documented `AQ_STARLARK_REPL_HISTORY`, `--indent` range, and `--detect-conflicts` defaults in `--help`.
- **Starlark Examples & Formal Verification Specs** (`examples/starlark/`, `specs/`):
  - Added four end-to-end Starlark examples with fixtures (incident triage, config drift/overlay merge, dependency CVE audit, log rollup).
  - Added five TLA+ specifications model-checking key state machines and invariants (atomic in-place writes, query/stream execution, REPL session state, parallel JSON/JSONL chunking, and conflict resolution).
- **Documentation & Release Automation** (`docs/`, `.github/workflows/`):
  - Refreshed the VitePress documentation site with a custom theme, Install guide, `outline: [2, 3]`, `editLink`, OG/Twitter metadata, and regenerated `0.3.0` benchmarks.
  - Added automatic `Cargo.toml`-driven tagging (`version-release.yml`), PGO release builds across Linux (`x86_64` & `aarch64` musl), macOS (`aarch64`), and Windows (`x86_64`), standalone static release binaries, bundled completions, and `SHA256SUMS.txt`.

### Changed

- **2.62× Faster Overall (`0.382×` geomean across 34 workloads vs. `0.2.1`) and Up to 5.4× Less Peak Memory:**
  - `yaml_to_json_20k`: **8.1× faster** (`171.0 → 21.1 ms`, `-47%` RSS)
  - `json_to_yaml_20k`: **7.0× faster** (`171.7 → 24.5 ms`)
  - `csv_to_json_150k`: **6.8× faster** (`115.6 → 17.0 ms`)
  - `with_entries_20k`: **6.1× faster** (`121.7 → 20.0 ms`)
  - `walk_downcase_20k`: **4.8× faster** (`89.6 → 18.7 ms`)
  - `del_fields_20k`: **4.0× faster** (`64.0 → 16.0 ms`)
  - `json_length_150k`: **3.9× faster** (`167.9 → 43.3 ms`, `359.4 → 66.4 MiB` RSS)
  - `toml_to_json_20k`: **2.9× faster** (`154.3 → 53.8 ms`, `-32%` RSS)
  - Against other tools (100-pair suite): **`0.23×` vs `jq 1.8.2`** (97/100 wins, 93/93 on record sizes), **`0.16×` vs `gojq`**, **`0.31×` vs `jaq 3.2.0`** (100/100), **`0.10×` vs `yq`**.
- **Buffered `--line-stream`:** Increased line-stream reader buffering to 64 KiB and wired field-projected JSONL parsing.

### Fixed

- **Starlark REPL Completions, Docs & Multiline Parsing** (`src/starlark.rs`, `src/app.rs`):
  - Fixed `:load dir/<TAB>` and `:load /<TAB>` path prefix splitting and command completion whitespace/argument boundaries (`:data`, `:aq`, `:doc :cmd`).
  - Added 28 standard Starlark builtins and control-flow keywords (`break`/`continue`/`pass`) to REPL completion and `:doc`, fixed 5 inaccurate `aq.*` helper descriptions, and added `*,` keyword-only parameter markers.
  - Fixed triple-quoted string edge cases and interactive multi-statement `def` block validation, added graceful fallback on empty or unwritable history paths, and handled leading-whitespace `:cmd` dispatch.
- **CLI Flag Ordering & Error Clarity** (`src/app.rs`):
  - Handled `--generate-completions` before `-f` file resolution, rejected `-f` combined with Starlark modes, fixed POSIX unquoted backslash handling in `AQ_FLAGS`, included `-P/--starlark-repl` in capability error messages, and removed internal `"in this slice"` phrasing from user-facing errors and help text.

## [0.2.1] - 2026-10-13

### Fixed

- Resolved a macOS (`aarch64-apple-darwin`) test race condition (`265a9bf`).

## [0.2.0] - 2026-10-13

### Added

- Full `jq` drop-in parity across builtins, CLI flags, `-f` query files, and `--stream` semantics.
- Large-dataset and multi-format benchmark suites comparing `aq` against `jq`, `gojq`, `jaq`, `yq`, `dasel`, and `mlr`.

### Changed

- Major query engine, JSON/JSONL parser, and serializer performance improvements.

## [0.1.4] - 2026-09-02

### Fixed

- Updated documentation, test assertions, and Clippy lints (`37f5a24`, `57349f8`).

## [0.1.3] - 2026-04-09

### Fixed

- Fixed in-place (`-i`) atomic editing when targeting files in the current directory (`3abe510`).
- Updated `Cargo.lock` (`72e9b17`).

## [0.1.2] - 2026-04-07

### Fixed

- Fixed floating-point precision checks on macOS (`935e498`) and documentation updates (`06bb45b`).

## [0.1.1] - 2026-04-07

### Fixed

- Fixed Windows release builds (`5fee241`).

## [0.1.0] - 2026-04-07

### Added

- Initial public release of `aq` — multi-format `jq`-compatible CLI for JSON, JSONL, YAML, TOML, CSV, and TSV with optional Starlark scripting and interactive REPL.
