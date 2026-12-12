---
layout: home

hero:
  name: aq
  text: Universal data query tool
  tagline: Fast jq-compatible queries for JSON, JSONL, YAML, TOML, CSV, TSV, tables, and Starlark scripting.
  image:
    src: /aq-mark.svg
    alt: aq logo
  actions:
    - theme: brand
      text: CLI Reference
      link: /cli
    - theme: alt
      text: Performance
      link: /performance
    - theme: alt
      text: Starlark
      link: /starlark

features:
  - title: jq-style query language
    details: Drop-in jq 1.8 semantics and result streams — 100% pass rate on the curated jq suite and harvested upstream tests.
  - title: More than JSON
    details: Pure-Rust parsing and rendering across JSON, JSONL, YAML 1.2, TOML, CSV, and TSV, plus aligned terminal tables.
  - title: Scriptable when needed
    details: Optional Starlark scripting and a persistent REPL with history, menu completion, and capability-gated file/env/time helpers.
  - title: Performance-focused
    details: Faster than jq, gojq, and jaq across real-world inputs, with multi-core parallel JSONL/CSV/TSV/YAML/JSON-array execution.
---

## What `aq` is

`aq` is a jq-style command-line tool for querying and transforming structured data across multiple file formats. The CLI is the product; the Rust crate behind it is not a supported library API. `aq` is pre-1.0, so flags and behavior can still evolve between minor releases.

## Install

::: code-group

```bash [Prebuilt Binaries]
# Download static binaries for Linux musl (x86_64 / aarch64),
# macOS (aarch64), or Windows (x86_64) from GitHub Releases:
# https://github.com/jpetrucciani/aq/releases
```

```bash [Cargo]
cargo install --git https://github.com/jpetrucciani/aq
```

```bash [Cargo (jq-only, no Starlark)]
cargo install --git https://github.com/jpetrucciani/aq --no-default-features
```

```bash [Nix]
nix-build -A bin
./result/bin/aq --version
```

:::

## Quick examples

```bash
# Filter JSON records with standard jq syntax
aq '.users[] | select(.age >= 30) | .name' users.json

# Convert YAML to JSON
aq -p yaml -o json '.services[].port' compose.yaml

# Render a terminal-aligned inspection table
aq -o table '.items[] | {name, status, owner}' data.json

# Stream unbounded JSONL logs line by line
aq --line-stream 'select(.status >= 500)' logs.jsonl

# Atomically rewrite config files in place
aq --in-place '.version = "2.0"' config.toml

# Merge overlays shallowly, recursively, or across many files
aq --slurp '.[0] + .[1]' base.yaml overlay.yaml
aq --slurp '.[0] * .[1]' base.yaml overlay.yaml
aq --slurp 'merge_all(true)' base.yaml env.yaml local.yaml
```

## Where to go next

- [CLI Reference](/cli) — formats, flags, streaming, in-place rewrites, shell completions, and `aq` builtins
- [Performance](/performance) — benchmarks vs `jq`, `gojq`, `jaq`, `yq`, `dasel`, and Miller
- [jq Compatibility](/jq-compatibility) — test suite coverage and known differences
- [Starlark](/starlark) — inline scripts, `main(data)` files, persistent REPL, and 94 `aq.*` helpers
