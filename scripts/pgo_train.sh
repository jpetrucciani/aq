#!/usr/bin/env bash
# Self-contained PGO profile collection workload for `aq`.
# Usage: scripts/pgo_train.sh <aq-binary> <profraw-dir>
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <aq-binary> <profraw-dir>" >&2
  exit 2
fi

BIN="$1"
PROF_DIR="$2"
DATA_DIR="$(mktemp -d)"
trap 'rm -rf "$DATA_DIR"' EXIT

mkdir -p "$PROF_DIR"
export LLVM_PROFILE_FILE="${PROF_DIR}/aq-%p-%m.profraw"

"$BIN" -n -c '[range(0; 5000) | {
  id: .,
  name: "user_\(.)",
  email: "user\(. % 97).\(. % 53)\(.)@example.\(if . % 2 == 0 then "com" else "org" end)",
  age: (18 + (. * 7 % 75)),
  score: ((. * 13 % 1000) / 10),
  active: (. % 3 != 0),
  tags: ["alpha", "beta_\(. % 11)", "gamma"],
  addr: { city: "city_\(. % 25)", zip: "\(10000 + .)", geo: { lat: (30 + (. % 20)), lon: (-120 + (. % 40)) } },
  notes: "hello world number \(.) with \"quotes\" and \\ slash"
}]' >"${DATA_DIR}/records.json"

"$BIN" -c '.[]' "${DATA_DIR}/records.json" >"${DATA_DIR}/records.jsonl"
cat \
  "${DATA_DIR}/records.jsonl" \
  "${DATA_DIR}/records.jsonl" \
  "${DATA_DIR}/records.jsonl" \
  "${DATA_DIR}/records.jsonl" \
  >"${DATA_DIR}/records-large.jsonl"
"$BIN" -o yaml . "${DATA_DIR}/records.json" >"${DATA_DIR}/records.yaml"
"$BIN" -o toml '{items: .}' "${DATA_DIR}/records.json" >"${DATA_DIR}/records.toml"
"$BIN" -o csv '["id","name","age","score","city"], (.[] | [.id, .name, .age, .score, .addr.city])' \
  "${DATA_DIR}/records.json" >"${DATA_DIR}/records.csv"

LEN="$("$BIN" length "${DATA_DIR}/records.json")"
if [ "$LEN" != "5000" ]; then
  echo "PGO training sanity check failed: expected length 5000, got ${LEN}" >&2
  exit 1
fi

"$BIN" . "${DATA_DIR}/records.json" >/dev/null
"$BIN" -c . "${DATA_DIR}/records.json" >/dev/null
"$BIN" -S -c . "${DATA_DIR}/records.json" >/dev/null
"$BIN" -c 'map(with_entries(.key |= ascii_upcase))' "${DATA_DIR}/records.json" >/dev/null
"$BIN" -c 'walk(if type == "string" then ascii_downcase else . end)' "${DATA_DIR}/records.json" >/dev/null
"$BIN" -c 'map(to_entries | from_entries)' "${DATA_DIR}/records.json" >/dev/null
"$BIN" -c 'map(del(.notes, .addr.geo))' "${DATA_DIR}/records.json" >/dev/null
"$BIN" -c 'group_by(.addr.city) | map({city: .[0].addr.city, n: length})' "${DATA_DIR}/records.json" >/dev/null
"$BIN" -c 'sort_by(.score) | map(.id)' "${DATA_DIR}/records.json" >/dev/null
# shellcheck disable=SC2016 # $r is a jq variable, not a shell variable
"$BIN" -c 'reduce .[] as $r ({}; .[$r.addr.city] += 1)' "${DATA_DIR}/records.json" >/dev/null
"$BIN" '[.[] | select(.email | test("^[a-z]+[0-9]+\\.[0-9]+@example\\.(com|org)$"))] | length' "${DATA_DIR}/records.json" >/dev/null
"$BIN" '[.[] | tojson | fromjson | .score] | add' "${DATA_DIR}/records.json" >/dev/null
"$BIN" -r '.[] | "\(.id): \(.name) score=\(.score)"' "${DATA_DIR}/records.json" >/dev/null
"$BIN" -c 'map(.age * 2 + .score / 3 - 1)' "${DATA_DIR}/records.json" >/dev/null
"$BIN" '[paths] | length' "${DATA_DIR}/records.json" >/dev/null
"$BIN" '[paths(scalars)] | length' "${DATA_DIR}/records.json" >/dev/null
"$BIN" 'first(.[] | select(.score > 95) | .id)' "${DATA_DIR}/records.json" >/dev/null
"$BIN" -c 'select(.age > 60) | .id' "${DATA_DIR}/records.jsonl" >/dev/null
"$BIN" -c 'select(.age > 85) | .id' "${DATA_DIR}/records-large.jsonl" >/dev/null
"$BIN" --line-stream -c 'select(.age > 60) | .id' "${DATA_DIR}/records.jsonl" >/dev/null
"$BIN" -o json -c . "${DATA_DIR}/records.yaml" >/dev/null
"$BIN" -o yaml . "${DATA_DIR}/records.json" >/dev/null
"$BIN" -o json -c . "${DATA_DIR}/records.toml" >/dev/null
"$BIN" -o json -c . "${DATA_DIR}/records.csv" >/dev/null
"$BIN" --tabular-coercion infer-scalars -o json -c . "${DATA_DIR}/records.csv" >/dev/null
"$BIN" --starlark 'len([r for r in data if r["age"] > 60])' "${DATA_DIR}/records.json" >/dev/null
"$BIN" --generate-completions bash >/dev/null
