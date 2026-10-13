# Starlark Examples

Run these from the repository root. Input files given on the command line resolve from the current directory; relative paths used inside a script (`aq.read*`, `aq.glob`, `load(...)`, `aq.write*`) resolve from the script's directory. The sample inputs live in `examples/starlark/data`.

Filesystem examples need `--starlark-filesystem`, which grants the script unrestricted read/write/delete access. The examples that write files take an `out_dir` and never modify the checked-in data.

## Worked Runs

Clean Kubernetes metadata copied from `kubectl get -o yaml` (`data/live_configmap.yaml`):

```bash
aq --starlark-file examples/starlark/clean_k8s_metadata.star --output-format yaml \
  examples/starlark/data/live_configmap.yaml
```

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: app-config
  namespace: staging
  annotations:
    note: keep-me
  labels:
    tier: backend
    managed-by: aq
```

Normalize and patch nested strings:

```bash
aq --starlark-file examples/starlark/normalize_strings.star --compact \
  examples/starlark/data/labels.json
```

```json
{"metadata":{"labels":{"tier":"BACKEND","name":"api"}},"items":["one",2]}
```

List ConfigMap names across the bundled manifest fixtures with a `load(...)`ed helper:

```bash
aq --slurp --starlark-file examples/starlark/config_map_names.star --starlark-filesystem \
  --output-format json --compact \
  examples/starlark/data/manifests/app.yaml examples/starlark/data/manifests/nested/bundle.yaml
```

```json
["app-config"]
```

Sanitize contacts with regexes and digests:

```bash
aq --starlark-file examples/starlark/sanitize_contacts.star examples/starlark/data/users.json
```

```json
[
  {
    "name": "bob",
    "email": "***@example.com",
    "token": "Ym9iQGV4YW1wbGUuY29t",
    "fingerprint": "520593f928475d27316cfd9cebad542a9f82cd891e5409669807a6bde2e4660a"
  },
  {
    "name": "alice",
    "email": "***@example.com",
    "token": "YWxpY2VAZXhhbXBsZS5jb20=",
    "fingerprint": "b0592e381d5b6b5b8e14a53e089e693779525183161310286e48597d54a062b9"
  },
  {
    "name": "carol",
    "email": "***@example.com",
    "token": "Y2Fyb2xAZXhhbXBsZS5jb20=",
    "fingerprint": "2ed33e0aa7553d7527424b4b574cc738f7c13ac1ac274b4c090ee5f203f7c94a"
  }
]
```

Generate a TOML application config from a script with no input:

```bash
aq -n --starlark-file examples/starlark/generate_app_toml.star --output-format toml
```

```toml
[app]
name = "aq"
port = 8443
features = [
    "query",
    "starlark",
]

[database]
host = "db.internal"
pool = 16
```

## Catalog

Commands assume `S=examples/starlark` and, for the writers, `OUT=$(mktemp -d)`.

| Script | What it shows | Command |
| --- | --- | --- |
| `calendar_rollup.star` | typed-date schedule summary | `aq -n --starlark-file $S/calendar_rollup.star` |
| `clean_k8s_metadata.star` | keep portable manifest metadata, drop live-object fields | `aq --starlark-file $S/clean_k8s_metadata.star -o yaml $S/data/live_configmap.yaml` |
| `config_map_names.star` | `load(...)` a helper module and list ConfigMap names | `aq --slurp --starlark-file $S/config_map_names.star --starlark-filesystem -o json $S/data/manifests/app.yaml $S/data/manifests/nested/bundle.yaml` |
| `embedded_config.star` | parse embedded YAML text and re-render it | `aq --starlark-file $S/embedded_config.star $S/data/embedded_config.json` |
| `emit_manifest_summaries.star` | write one JSON summary per bundled manifest into `out_dir` | `printf '{"out_dir":"%s"}' "$OUT" \| aq --starlark-file $S/emit_manifest_summaries.star --starlark-filesystem` |
| `emit_note_copies.star` | batch-copy and annotate note files into `out_dir` | `printf '{"out_dir":"%s"}' "$OUT" \| aq --starlark-file $S/emit_note_copies.star --starlark-filesystem` |
| `find_secretish_fields.star` | locate and describe secret-like fields | `aq --starlark-file $S/find_secretish_fields.star $S/data/secrets.json` |
| `fingerprint_library.star` | hash bundled library files | `aq -n --starlark-file $S/fingerprint_library.star --starlark-filesystem` |
| `generate_app_toml.star` | emit a TOML config without input | `aq -n --starlark-file $S/generate_app_toml.star -o toml` |
| `library_index.star` | glob plus resolve/relative path helpers | `aq -n --starlark-file $S/library_index.star --starlark-filesystem` |
| `manifest_summary.star` | `aq.query_all(...)` over a slurped manifest bundle | `aq --slurp --starlark-file $S/manifest_summary.star -o json $S/data/manifests/app.yaml $S/data/manifests/nested/bundle.yaml` |
| `manifest_tree_summary.star` | read a manifest tree with `aq.read_glob_all(...)` | `aq -n --starlark-file $S/manifest_tree_summary.star --starlark-filesystem` |
| `merge_overlay.star` | deep-merge `base` and `overlay`, drop nulls | `aq --starlark-file $S/merge_overlay.star $S/data/overlay.json` |
| `normalize_note_files.star` | copy notes into `out_dir`, then `aq.rewrite_text(...)` the copies | `printf '{"paths":["data/notes/alpha.txt","data/notes/nested/beta.txt"],"out_dir":"%s"}' "$OUT" \| aq --starlark-file $S/normalize_note_files.star --starlark-filesystem` |
| `normalize_strings.star` | trim and patch nested strings with `aq.walk_paths(...)` | `aq --starlark-file $S/normalize_strings.star $S/data/labels.json` |
| `redact_secretish_fields.star` | omit secret-like values by path predicate | `aq --starlark-file $S/redact_secretish_fields.star $S/data/secrets.json` |
| `sanitize_contacts.star` | mask emails, base64 and blake3 fingerprints | `aq --starlark-file $S/sanitize_contacts.star $S/data/users.json` |
| `self_inventory.star` | walk bundled library files | `aq -n --starlark-file $S/self_inventory.star --starlark-filesystem` |
| `shift_release_window.star` | typed datetime arithmetic | `aq -n --starlark-file $S/shift_release_window.star` |
| `stage_report.star` | write a JSON report into `out_dir` and `aq.stat(...)` it | `printf '{"name":"alice","out_dir":"%s"}' "$OUT" \| aq --starlark-file $S/stage_report.star --starlark-filesystem` |
| `time_snapshot.star` | `now`, `today`, and `timedelta` helpers | `aq -n --starlark-file $S/time_snapshot.star --starlark-time` |
| `users_over_30.star` | filter users with `aq.query_all(...)` | `aq --starlark-file $S/users_over_30.star $S/data/users.json` |
