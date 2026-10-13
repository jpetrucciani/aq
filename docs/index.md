---
layout: home

hero:
  name: aq
  text: Universal data query tool
  tagline: jq-style queries for JSON, JSONL, YAML, TOML, CSV, TSV, and human-readable tables.
  actions:
    - theme: brand
      text: CLI Reference
      link: /cli
    - theme: alt
      text: Performance
      link: /performance
    - theme: alt
      text: jq Compatibility
      link: /jq-compatibility
    - theme: alt
      text: Starlark
      link: /starlark

features:
  - title: jq-style query language
    details: aq follows jq-style result streams and expression semantics rather than inventing a second query model.
  - title: More than JSON
    details: Read and write JSON, JSONL, YAML, TOML, CSV, and TSV, plus render output-only tables for inspection.
  - title: Scriptable when needed
    details: Optional Starlark integration adds structured file I/O, transforms, automation helpers, and a persistent REPL without changing the core CLI model.
  - title: Performance-focused
    details: Benchmarked against jq on large files and on jq's own test corpus, with the numbers published on the Performance page.
---

## What `aq` is

`aq` is a jq-style command-line tool for querying and transforming structured data across multiple file formats. The CLI is the product; the Rust crate behind it is not a supported library API. `aq` is pre-1.0, so flags and behavior can still change between releases.

## Quick examples

```bash
aq '.users[] | select(.age >= 30) | .name' users.json
aq -p yaml -o json '.services[].port' compose.yaml
aq -o table '.items[] | {name, status, owner}' data.json
aq --line-stream 'select(.status >= 500)' logs.jsonl
aq --in-place '.version = "2.0"' config.toml
aq --slurp '.[0] + .[1]' base.yaml overlay.yaml
aq --slurp '.[0] * .[1]' base.yaml overlay.yaml
aq --slurp 'merge_all(true)' base.yaml env.yaml local.yaml
```

## Where to go next

- [CLI Reference](/cli)
- [Performance](/performance)
- [jq Compatibility](/jq-compatibility)
- [Starlark](/starlark)
